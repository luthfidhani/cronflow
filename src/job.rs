//! YAML models: `cronflow.yaml` (central config) and the job files under `jobs/`.
use anyhow::{Context, Result, bail, ensure};
use chrono::{DateTime, TimeZone, Utc};
use chrono_tz::Tz;
use croner::Cron;
use indexmap::IndexMap;
use serde::{Deserialize, Deserializer};
use serde_json::{Value, json};
use std::{collections::BTreeMap, fs, path::{Path, PathBuf}, str::FromStr, sync::Arc};

pub type Env = IndexMap<String, Value>;

#[derive(Deserialize, Clone, Default)]
#[serde(deny_unknown_fields, default)]
pub struct Defaults {
    pub retries: Option<i64>,
    #[serde(deserialize_with = "duration")]
    pub retry_delay: Option<u64>,
    #[serde(deserialize_with = "duration")]
    pub timeout: Option<u64>,
}

/// Shell commands run on state changes. A job overrides the central one; "" disables it.
#[derive(Deserialize, Clone, Default)]
#[serde(deny_unknown_fields, default)]
pub struct Hooks {
    pub task_failure: Option<String>,
    pub job_failure: Option<String>,
    pub job_success: Option<String>,
}

#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields, default)]
pub struct Config {
    pub host: String,
    pub port: u16,
    pub base_url: Option<String>,
    pub timezone: Tz,
    pub parallelism: usize,
    pub env: Env,
    pub defaults: Defaults,
    pub on: Hooks,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            host: "127.0.0.1".into(), port: 8080, base_url: None, timezone: Tz::UTC, parallelism: 16,
            env: Env::new(), defaults: Defaults::default(), on: Hooks::default(),
        }
    }
}

impl Config {
    pub fn load(root: &Path) -> Result<Config> {
        let path = root.join("cronflow.yaml");
        if !path.exists() { return Ok(Config::default()); }
        let text = fs::read_to_string(&path)?;
        if text.trim().is_empty() { return Ok(Config::default()); }
        let cfg: Config = serde_yaml_ng::from_str(&text).context("cronflow.yaml")?;
        ensure!(cfg.parallelism > 0, "cronflow.yaml: parallelism must be at least 1");
        Ok(cfg)
    }
    pub fn url(&self) -> String {
        self.base_url.clone().unwrap_or_else(|| format!("http://{}:{}", self.host, self.port)).trim_end_matches('/').into()
    }
}

#[derive(Deserialize, Clone, Copy, Default, PartialEq, Debug)]
#[serde(rename_all = "snake_case")]
pub enum Rule { #[default] AllSuccess, NoneFailed, AllDone, OneFailed }

#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct Task {
    pub run: String,
    #[serde(default, deserialize_with = "one_or_many")]
    pub depends_on: Vec<String>,
    #[serde(default)]
    pub trigger_rule: Rule,
    #[serde(default)]
    pub env: Env,
    pub retries: Option<i64>,
    #[serde(default, deserialize_with = "duration")]
    pub retry_delay: Option<u64>,
    #[serde(default, deserialize_with = "duration")]
    pub timeout: Option<u64>,
}

fn one() -> i64 { 1 }

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobFile {
    pub id: Option<String>,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub owner: String,
    #[serde(default)]
    pub tags: Vec<String>,
    pub schedule: Option<String>,
    pub timezone: Option<Tz>,
    #[serde(default)]
    pub catchup: bool,
    #[serde(default = "one")]
    pub max_active_runs: i64,
    #[serde(default)]
    pub env: Env,
    #[serde(default)]
    pub defaults: Defaults,
    #[serde(default)]
    pub on: Hooks,
    pub tasks: IndexMap<String, Task>,
}

pub struct Job {
    pub id: String,
    pub dir: PathBuf,
    pub path: PathBuf,
    pub yaml: String,
    pub cron: Option<Cron>,
    pub tz: Tz,
    /// Task ids, parents always before children.
    pub order: Vec<String>,
    pub f: JobFile,
}

impl Job {
    pub fn parse(path: &Path, default_id: &str, yaml: String, tz: Tz) -> Result<Job> {
        let f: JobFile = serde_yaml_ng::from_str(&yaml)?;
        let id = f.id.clone().unwrap_or_else(|| default_id.into());
        check_id(&id)?;
        ensure!(!f.tasks.is_empty(), "job has no tasks");
        ensure!(f.max_active_runs > 0, "max_active_runs must be at least 1");
        f.tasks.keys().try_for_each(|t| check_id(t))?;
        let cron = f.schedule.as_deref()
            .map(|s| Cron::from_str(s).map_err(|e| anyhow::anyhow!("schedule \"{s}\": {e}"))).transpose()?;
        let order = topo(&f.tasks)?;
        let tz = f.timezone.unwrap_or(tz);
        let dir = path.parent().unwrap_or(Path::new(".")).to_path_buf();
        Ok(Job { id, dir, path: path.into(), yaml, cron, tz, order, f })
    }

    pub fn next_after(&self, ms: i64) -> Option<i64> {
        let from = self.tz.timestamp_millis_opt(ms).single()?;
        self.cron.as_ref()?.find_next_occurrence(&from, false).ok().map(|d| d.timestamp_millis())
    }

    /// `task` plus everything that transitively depends on it, in run order.
    pub fn downstream(&self, task: &str) -> Vec<String> {
        let mut hit = vec![task.to_string()];
        for id in &self.order {
            if !hit.contains(id) && self.f.tasks[id].depends_on.iter().any(|d| hit.contains(d)) { hit.push(id.clone()); }
        }
        hit
    }

    /// (retries, retry_delay secs, timeout secs): task, then job defaults, then central defaults.
    pub fn limits(&self, task: &Task, cfg: &Config) -> (i64, u64, Option<u64>) {
        let (j, c) = (&self.f.defaults, &cfg.defaults);
        (
            task.retries.or(j.retries).or(c.retries).unwrap_or(0),
            task.retry_delay.or(j.retry_delay).or(c.retry_delay).unwrap_or(60),
            task.timeout.or(j.timeout).or(c.timeout),
        )
    }

    pub fn json(&self, cfg: &Config) -> Value {
        let tasks: Vec<Value> = self.f.tasks.iter().map(|(id, t)| {
            let (retries, retry_delay, timeout) = self.limits(t, cfg);
            json!({"id": id, "run": t.run, "deps": t.depends_on, "rule": rule_name(t.trigger_rule),
                   "retries": retries, "retry_delay": retry_delay, "timeout": timeout})
        }).collect();
        json!({
            "id": self.id, "description": self.f.description, "owner": self.f.owner, "tags": self.f.tags,
            "schedule": self.f.schedule, "schedule_text": self.cron.as_ref().map(|c| c.describe()),
            "timezone": self.tz.name(), "catchup": self.f.catchup, "max_active_runs": self.f.max_active_runs,
            "path": self.path, "yaml": self.yaml, "tasks": tasks,
        })
    }
}

pub fn rule_name(r: Rule) -> &'static str {
    match r { Rule::AllSuccess => "all_success", Rule::NoneFailed => "none_failed", Rule::AllDone => "all_done", Rule::OneFailed => "one_failed" }
}

/// Ids become directory names and URLs, so keep them boring.
fn check_id(id: &str) -> Result<()> {
    let ok = !id.is_empty() && !id.starts_with('.') && id.chars().all(|c| c.is_ascii_alphanumeric() || "_-.".contains(c));
    ensure!(ok, "invalid id \"{id}\": use letters, digits, _ - .");
    Ok(())
}

/// Topological order, keeping YAML order where possible. Fails on cycles and unknown parents.
fn topo(tasks: &IndexMap<String, Task>) -> Result<Vec<String>> {
    for (id, t) in tasks {
        for d in &t.depends_on { ensure!(tasks.contains_key(d), "task \"{id}\" depends on unknown task \"{d}\""); }
    }
    let mut order: Vec<String> = vec![];
    while order.len() < tasks.len() {
        let next = tasks.iter().find(|(id, t)| !order.contains(id) && t.depends_on.iter().all(|d| order.contains(d)));
        match next {
            Some((id, _)) => order.push(id.clone()),
            None => {
                let left: Vec<_> = tasks.keys().filter(|k| !order.contains(k)).cloned().collect();
                bail!("dependency cycle between: {}", left.join(", "));
            }
        }
    }
    Ok(order)
}

/// Reads `jobs/<id>.yaml` and `jobs/<id>/job.yaml`. A broken file only affects itself.
pub fn load_jobs(root: &Path, tz: Tz) -> (BTreeMap<String, Arc<Job>>, BTreeMap<String, String>) {
    let (mut jobs, mut errors) = (BTreeMap::<String, Arc<Job>>::new(), BTreeMap::new());
    let mut entries: Vec<PathBuf> = fs::read_dir(root.join("jobs")).into_iter().flatten().flatten().map(|e| e.path()).collect();
    entries.sort();
    for entry in entries {
        let path = if entry.is_dir() {
            match ["job.yaml", "job.yml"].iter().map(|n| entry.join(n)).find(|p| p.exists()) { Some(p) => p, None => continue }
        } else if entry.extension().is_some_and(|e| e == "yaml" || e == "yml") { entry.clone() } else { continue };
        let default_id = entry.file_stem().unwrap_or_default().to_string_lossy().to_string();
        let parsed = fs::read_to_string(&path).map_err(Into::into).and_then(|y| Job::parse(&path, &default_id, y, tz))
            .and_then(|j| match jobs.get(&j.id) {
                Some(o) => bail!("job id \"{}\" is already used by {}", j.id, o.path.display()),
                None => Ok(j),
            });
        match parsed {
            Ok(j) => { jobs.insert(j.id.clone(), Arc::new(j)); }
            Err(e) => { errors.insert(path.strip_prefix(root).unwrap_or(&path).display().to_string(), format!("{e:#}")); }
        }
    }
    (jobs, errors)
}

pub fn iso(ms: i64, tz: Tz) -> DateTime<Tz> {
    Utc.timestamp_millis_opt(ms).single().unwrap_or_default().with_timezone(&tz)
}

/// Env values may be written as YAML numbers or booleans.
pub fn scalar(v: &Value) -> String {
    match v { Value::String(s) => s.clone(), Value::Null => String::new(), v => v.to_string() }
}

/// Seconds as a number, or "30s" / "5m" / "2h" / "1d".
fn duration<'de, D: Deserializer<'de>>(d: D) -> std::result::Result<Option<u64>, D::Error> {
    let Some(v) = Option::<Value>::deserialize(d)? else { return Ok(None) };
    let s = scalar(&v);
    let (num, unit) = s.split_at(s.trim_end_matches(char::is_alphabetic).len());
    let mult = match unit { "" | "s" => 1, "m" => 60, "h" => 3600, "d" => 86400, _ => 0 };
    match num.trim().parse::<u64>() {
        Ok(n) if mult > 0 => Ok(Some(n * mult)),
        _ => Err(serde::de::Error::custom(format!("invalid duration \"{s}\": use seconds or 30s, 5m, 2h, 1d"))),
    }
}

fn one_or_many<'de, D: Deserializer<'de>>(d: D) -> std::result::Result<Vec<String>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum E { One(String), Many(Vec<String>) }
    Ok(match E::deserialize(d)? { E::One(s) => vec![s], E::Many(v) => v })
}

#[cfg(test)]
mod tests {
    use super::*;
    fn job(y: &str) -> Result<Job> { Job::parse(Path::new("jobs/t.yaml"), "t", y.into(), Tz::Asia__Jakarta) }

    #[test]
    fn dag_order_and_downstream() {
        let j = job("tasks: {c: {run: x, depends_on: [a, b]}, a: {run: x}, b: {run: x, depends_on: a}, z: {run: x}}").unwrap();
        assert_eq!(j.order, ["a", "b", "c", "z"]);
        assert_eq!(j.downstream("b"), ["b", "c"]);
    }

    #[test]
    fn rejects_bad_files() {
        let msg = |y| format!("{:#}", job(y).err().expect("should fail"));
        assert!(msg("tasks: {a: {run: x, depends_on: b}, b: {run: x, depends_on: a}}").contains("cycle"));
        assert!(msg("tasks: {a: {run: x, depends_on: nope}}").contains("unknown task"));
        assert!(msg("tasks: {../a: {run: x}}").contains("invalid id"));
        assert!(msg("schedule: '99 * * * *'\ntasks: {a: {run: x}}").contains("schedule"));
        assert!(msg("tasks: {a: {run: x, retry: 1}}").contains("unknown field"));
    }

    #[test]
    fn cron_uses_job_timezone_and_durations_parse() {
        let j = job("schedule: '0 7 * * *'\ntasks: {a: {run: x, timeout: 5m, retry_delay: 10}}").unwrap();
        // 07:00 in Jakarta is 00:00 UTC
        assert_eq!(j.next_after(0), Some(86_400_000));
        assert_eq!(j.limits(&j.f.tasks["a"], &Config::default()), (0, 10, Some(300)));
    }
}
