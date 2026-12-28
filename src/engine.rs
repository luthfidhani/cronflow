//! Scheduler and executor. SQLite holds all state: the loop looks at it, starts what is ready and
//! writes results back, so "clear" and "mark as" are plain state changes.
use crate::{db::{Db, now}, job::{Config, Env, Job, Rule, iso, load_jobs, scalar}};
use anyhow::{Context, Result, anyhow, bail, ensure};
use rusqlite::{OptionalExtension, params};
use std::{
    collections::{BTreeMap, HashMap}, fs, path::{Path, PathBuf}, process::Stdio,
    sync::{Arc, Mutex, RwLock, atomic::{AtomicBool, Ordering}}, time::Duration,
};
use tokio::{io::{AsyncBufReadExt, AsyncRead, AsyncWriteExt, BufReader}, process::Command, sync::{Notify, oneshot}, time::{sleep, timeout}};

/// A task exiting with this code is "skipped" (same convention as Airflow). Use it to branch.
const SKIP_EXIT_CODE: i32 = 99;

pub struct App {
    pub root: PathBuf,
    pub db: Db,
    cfg: RwLock<Arc<Config>>,
    pub jobs: RwLock<BTreeMap<String, Arc<Job>>>,
    pub errors: RwLock<BTreeMap<String, String>>,
    pub wake: Notify,
    /// Live processes; sending on the channel stops one.
    running: Mutex<HashMap<(i64, String), Option<oneshot::Sender<()>>>>,
    stopping: AtomicBool,
}

struct Run { id: i64, job_id: String, kind: String, logical: i64, conf: Option<String> }

#[derive(Debug, PartialEq)]
pub enum Decision { Wait, Run, Skip, UpstreamFailed }

pub fn decide(rule: Rule, parents: &[&str]) -> Decision {
    let failed = parents.iter().any(|s| matches!(*s, "failed" | "upstream_failed"));
    let skipped = parents.contains(&"skipped");
    let done = parents.iter().all(|s| is_done(s));
    match rule {
        Rule::AllSuccess | Rule::NoneFailed if failed => Decision::UpstreamFailed,
        Rule::AllSuccess if skipped => Decision::Skip,
        Rule::OneFailed if failed => Decision::Run,
        Rule::OneFailed if done => Decision::Skip,
        _ if done => Decision::Run,
        _ => Decision::Wait,
    }
}

fn is_done(s: &str) -> bool { matches!(s, "success" | "failed" | "upstream_failed" | "skipped") }

impl App {
    pub fn open(root: PathBuf) -> Result<Arc<App>> {
        let cfg = Config::load(&root)?;
        let app = App {
            db: Db::open(&root)?, root, cfg: RwLock::new(Arc::new(cfg)), jobs: Default::default(), errors: Default::default(),
            wake: Notify::new(), running: Default::default(), stopping: AtomicBool::new(false),
        };
        app.reload();
        Ok(Arc::new(app))
    }

    pub fn cfg(&self) -> Arc<Config> { self.cfg.read().unwrap().clone() }

    pub fn job(&self, id: &str) -> Result<Arc<Job>> {
        self.jobs.read().unwrap().get(id).cloned().ok_or_else(|| anyhow!("Job \"{id}\" not found"))
    }

    /// Re-reads YAML. A file that breaks while the server runs keeps its last good version.
    fn reload(&self) {
        let cfg_err = match Config::load(&self.root) {
            Ok(c) => { *self.cfg.write().unwrap() = Arc::new(c); None }
            Err(e) => Some(format!("{e:#}")),
        };
        let (mut jobs, mut errors) = load_jobs(&self.root, self.cfg().timezone);
        let mut cur = self.jobs.write().unwrap();
        for (id, old) in cur.iter() {
            let path = old.path.strip_prefix(&self.root).unwrap_or(&old.path).display().to_string();
            if errors.contains_key(&path) && !jobs.contains_key(id) { jobs.insert(id.clone(), old.clone()); }
        }
        *cur = jobs;
        if let Some(e) = cfg_err { errors.insert("cronflow.yaml".into(), e); }
        *self.errors.write().unwrap() = errors;
    }

    pub async fn run_loop(self: Arc<Self>) {
        if let Err(e) = self.recover() { eprintln!("recovery: {e:#}"); }
        let mut last_load = now();
        loop {
            if self.stopping.load(Ordering::SeqCst) { return; }
            if now() - last_load > 5000 { self.reload(); last_load = now(); }
            if let Err(e) = self.tick() { eprintln!("scheduler: {e:#}"); }
            let _ = timeout(Duration::from_secs(1), self.wake.notified()).await;
        }
    }

    /// Tasks still "running" at startup lost their server: count that as a failed attempt.
    // ponytail: after a SIGKILL/power loss of the server a child may still be alive; store the pid if that ever bites
    fn recover(self: &Arc<Self>) -> Result<()> {
        for r in self.db.rows("SELECT t.run_id, t.task_id, t.try, r.job_id FROM tasks t JOIN runs r ON r.id = t.run_id WHERE t.state = 'running'", [])? {
            let (run, task, job) = (r["run_id"].as_i64().unwrap_or(0), r["task_id"].as_str().unwrap_or(""), r["job_id"].as_str().unwrap_or(""));
            match self.job(job) {
                Ok(j) if j.f.tasks.contains_key(task) =>
                    self.finish(&j, &self.run(run)?, task, r["try"].as_i64().unwrap_or(0), Err(anyhow!("server stopped while the task was running")), None)?,
                _ => { self.db.exec("UPDATE tasks SET state='failed', ended_at=? WHERE run_id=? AND task_id=?", params![now(), run, task])?; }
            }
        }
        Ok(())
    }

    fn run(&self, id: i64) -> Result<Run> {
        self.db.lock().query_row("SELECT id, job_id, kind, logical_date, conf FROM runs WHERE id = ?", [id], row_to_run)
            .optional()?.ok_or_else(|| anyhow!("Run {id} not found"))
    }

    fn runs_in(&self, state: &str) -> Result<Vec<Run>> {
        let c = self.db.lock();
        let mut st = c.prepare_cached("SELECT id, job_id, kind, logical_date, conf FROM runs WHERE state = ? ORDER BY id")?;
        Ok(st.query_map([state], row_to_run)?.collect::<rusqlite::Result<_>>()?)
    }

    fn tick(self: &Arc<Self>) -> Result<()> {
        let jobs = self.jobs.read().unwrap().clone();
        for job in jobs.values() {
            if let Err(e) = self.schedule(job, now()) { eprintln!("schedule {}: {e:#}", job.id); }
        }
        let mut active: HashMap<String, i64> = HashMap::new();
        for r in self.runs_in("running")? { *active.entry(r.job_id).or_default() += 1; }
        for r in self.runs_in("queued")? {
            let Some(job) = jobs.get(&r.job_id) else { continue };
            let n = active.entry(r.job_id).or_default();
            if *n < job.f.max_active_runs {
                *n += 1;
                self.db.exec("UPDATE runs SET state='running', started_at=? WHERE id=? AND state='queued'", params![now(), r.id])?;
            }
        }
        for r in self.runs_in("running")? {
            let Some(job) = jobs.get(&r.job_id) else { continue };
            if let Err(e) = self.advance(job, &r) { eprintln!("run {} of {}: {e:#}", r.id, job.id); }
        }
        Ok(())
    }

    fn schedule(&self, job: &Job, now: i64) -> Result<()> {
        let spec = format!("{} {}", job.f.schedule.as_deref().unwrap_or(""), job.tz.name());
        let row: Option<(bool, String, Option<i64>)> = self.db.lock()
            .query_row("SELECT paused, schedule, next_run FROM jobs WHERE id = ?", [&job.id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).optional()?;
        let next = match row {
            Some((paused, s, next)) if s == spec => if paused { return Ok(()) } else { next },
            _ => {
                self.db.exec("INSERT INTO jobs(id, schedule, next_run) VALUES(?1,?2,?3) ON CONFLICT(id) DO UPDATE SET schedule=?2, next_run=?3",
                    params![job.id, spec, job.next_after(now)])?;
                return Ok(());
            }
        };
        let Some(mut fire) = next.filter(|n| *n <= now) else { return Ok(()) };
        let mut after = job.next_after(fire);
        // Server was down for a while: run only the latest missed slot, unless the job wants them all.
        while let Some(a) = after.filter(|a| !job.f.catchup && *a <= now) { fire = a; after = job.next_after(a); }
        self.create_run(job, "scheduled", fire, None)?;
        self.db.exec("UPDATE jobs SET next_run=? WHERE id=?", params![after, job.id])?;
        Ok(())
    }

    pub fn create_run(&self, job: &Job, kind: &str, logical: i64, conf: Option<&str>) -> Result<i64> {
        let mut c = self.db.lock();
        let tx = c.transaction()?;
        let n = tx.execute("INSERT OR IGNORE INTO runs(job_id, kind, logical_date, state, conf, queued_at) VALUES(?,?,?,'queued',?,?)",
            params![job.id, kind, logical, conf, now()])?;
        let id = tx.last_insert_rowid();
        if n > 0 { for t in &job.order { tx.execute("INSERT INTO tasks(run_id, task_id) VALUES(?,?)", params![id, t])?; } }
        tx.commit()?;
        Ok(id)
    }

    /// Moves one run forward: starts ready tasks, propagates skips and failures, closes the run.
    fn advance(self: &Arc<Self>, job: &Arc<Job>, run: &Run) -> Result<()> {
        let mut st: HashMap<String, (String, Option<i64>)> = {
            let c = self.db.lock();
            let mut q = c.prepare_cached("SELECT task_id, state, retry_at FROM tasks WHERE run_id = ?")?;
            q.query_map([run.id], |r| Ok((r.get(0)?, (r.get(1)?, r.get(2)?))))?.collect::<rusqlite::Result<_>>()?
        };
        let set = |task: &str, from: &str, to: &str| self.db.exec(
            "UPDATE tasks SET state=?1, ended_at=CASE WHEN ?1='queued' THEN NULL ELSE ?2 END WHERE run_id=?3 AND task_id=?4 AND state=?5",
            params![to, now(), run.id, task, from]);
        for id in &job.order {
            let Some((state, retry_at)) = st.get(id).cloned() else { continue };
            let decision = match state.as_str() {
                "pending" | "queued" => {
                    let parents: Vec<&str> = job.f.tasks[id].depends_on.iter().filter_map(|d| st.get(d)).map(|s| s.0.as_str()).collect();
                    decide(job.f.tasks[id].trigger_rule, &parents)
                }
                "up_for_retry" if retry_at.is_none_or(|t| t <= now()) => Decision::Run,
                _ => continue,
            };
            let to = match decision {
                Decision::Wait => continue,
                Decision::Skip => "skipped",
                Decision::UpstreamFailed => "upstream_failed",
                Decision::Run => {
                    if self.start(job, run, id)? { "running" } else if state == "pending" { "queued" } else { continue }
                }
            };
            if to != "running" { set(id, &state, to)?; }
            st.insert(id.clone(), (to.into(), None));
        }
        // Tasks deleted from the YAML while the run was open can never start.
        for (id, s) in st.iter_mut().filter(|(id, s)| !job.f.tasks.contains_key(*id) && !is_done(&s.0) && s.0 != "running") {
            set(id, &s.0, "skipped")?;
            s.0 = "skipped".into();
        }
        if st.values().all(|s| is_done(&s.0)) {
            let failed = st.values().any(|s| s.0.ends_with("failed"));
            let state = if failed { "failed" } else { "success" };
            let n = self.db.exec("UPDATE runs SET state=?1, ended_at=COALESCE((SELECT MAX(ended_at) FROM tasks WHERE run_id=?2), ?3) WHERE id=?2 AND state='running'",
                params![state, run.id, now()])?;
            if n > 0 { self.hook(job, run, None, 0, state, ""); }
        }
        Ok(())
    }

    /// Starts a task if there is a free slot. Returns false when it has to wait.
    fn start(self: &Arc<Self>, job: &Arc<Job>, run: &Run, task: &str) -> Result<bool> {
        let key = (run.id, task.to_string());
        let (tx, rx) = oneshot::channel();
        {
            let mut running = self.running.lock().unwrap();
            // The previous attempt may still be shutting down after a "clear".
            if self.stopping.load(Ordering::SeqCst) || running.len() >= self.cfg().parallelism || running.contains_key(&key) { return Ok(false); }
            running.insert(key.clone(), Some(tx));
        }
        let begin = || -> Result<Option<i64>> {
            let c = self.db.lock();
            let attempt = c.query_row("UPDATE tasks SET state='running', try=try+1, started_at=?1, ended_at=NULL, retry_at=NULL, exit_code=NULL
                WHERE run_id=?2 AND task_id=?3 AND state IN ('pending','queued','up_for_retry') RETURNING try", params![now(), run.id, task], |r| r.get(0)).optional()?;
            c.execute("DELETE FROM xcoms WHERE run_id=? AND task_id=?", params![run.id, task])?;
            Ok(attempt)
        };
        let attempt = match begin() {
            Ok(Some(a)) => a,
            other => { self.running.lock().unwrap().remove(&key); return other.map(|_| false); }
        };
        let (app, job, run, task) = (self.clone(), job.clone(), Run { job_id: run.job_id.clone(), kind: run.kind.clone(), conf: run.conf.clone(), ..*run }, task.to_string());
        tokio::spawn(async move {
            let res = app.execute(&job, &run, &task, attempt, rx).await;
            // On shutdown leave the row "running": recover() deals with it at the next start.
            if !app.stopping.load(Ordering::SeqCst) {
                let code = res.as_ref().ok().copied();
                let res = res.and_then(|c| if c == 0 || c == SKIP_EXIT_CODE { Ok(c) } else { Err(anyhow!("exit code {c}")) });
                if let Err(e) = app.finish(&job, &run, &task, attempt, res, code) { eprintln!("finish {}/{task}: {e:#}", job.id); }
            }
            app.running.lock().unwrap().remove(&key);
            app.wake.notify_one();
        });
        Ok(true)
    }

    fn finish(self: &Arc<Self>, job: &Arc<Job>, run: &Run, task: &str, attempt: i64, res: Result<i32>, code: Option<i32>) -> Result<()> {
        let (retries, delay, _) = job.limits(&job.f.tasks[task], &self.cfg());
        let base: i64 = self.db.lock().query_row("SELECT base_try FROM tasks WHERE run_id=? AND task_id=?", params![run.id, task], |r| r.get(0))?;
        let retry = res.is_err() && attempt - base <= retries;
        let state = match &res { Ok(SKIP_EXIT_CODE) => "skipped", Ok(_) => "success", Err(_) if retry => "up_for_retry", Err(_) => "failed" };
        // Only if this attempt still owns the row: it may have been cleared or marked meanwhile.
        let n = self.db.exec("UPDATE tasks SET state=?, ended_at=?, exit_code=?, retry_at=? WHERE run_id=? AND task_id=? AND state='running' AND try=?",
            params![state, now(), code, retry.then(|| now() + delay as i64 * 1000), run.id, task, attempt])?;
        if n > 0 && let Err(e) = res {
            self.db.event(&job.id, Some(run.id), Some(task), state, &format!("{e:#}"));
            if state == "failed" { self.hook(job, run, Some(task), attempt, state, &format!("{e:#}")); }
        }
        Ok(())
    }

    /// Everything a task process sees on top of the server's own environment.
    fn env(&self, job: &Job, run: &Run, task: Option<&str>, attempt: i64) -> Result<Vec<(String, String)>> {
        let (cfg, date) = (self.cfg(), iso(run.logical, job.tz));
        let shared = self.root.join("shared").display().to_string();
        let mut path = vec![PathBuf::from(&shared)];
        path.extend(std::env::current_exe()?.parent().map(Path::to_path_buf));
        path.extend(std::env::split_paths(&std::env::var_os("PATH").unwrap_or_default()));
        let pypath = std::env::var("PYTHONPATH").map(|p| format!("{shared}:{p}")).unwrap_or(shared.clone());
        let mut out: Vec<(String, String)> = vec![
            ("PATH".into(), std::env::join_paths(path)?.to_string_lossy().into()),
            ("PYTHONPATH".into(), pypath),
            ("PYTHONUNBUFFERED".into(), "1".into()),
        ];
        let empty = Env::new();
        let task_env = task.map(|t| &job.f.tasks[t].env).unwrap_or(&empty);
        for (k, v) in cfg.env.iter().chain(&job.f.env).chain(task_env) { out.push((k.clone(), self.render(&scalar(v)).with_context(|| format!("env {k}"))?)); }
        for (k, v) in [
            ("HOME", self.root.display().to_string()), ("SHARED", shared), ("JOB", job.id.clone()), ("TASK", task.unwrap_or("").into()),
            ("RUN_ID", run.id.to_string()), ("RUN_KIND", run.kind.clone()), ("TRY", attempt.to_string()), ("DS", date.format("%Y-%m-%d").to_string()),
            ("LOGICAL_DATE", date.to_rfc3339()), ("CONF", run.conf.clone().unwrap_or("{}".into())),
            ("URL", format!("{}/#/job/{}?run={}{}", cfg.url(), job.id, run.id, task.map(|t| format!("&task={t}&tab=logs")).unwrap_or_default())),
        ] { out.push((format!("CRONFLOW_{k}"), v)); }
        Ok(out)
    }

    /// Replaces `{{ var.KEY }}` with a variable's value.
    fn render(&self, s: &str) -> Result<String> {
        let (mut out, mut rest) = (String::new(), s);
        while let Some((before, tail)) = rest.split_once("{{") {
            let (expr, after) = tail.split_once("}}").ok_or_else(|| anyhow!("missing }}}} in \"{s}\""))?;
            let key = expr.trim().strip_prefix("var.").ok_or_else(|| anyhow!("only {{{{ var.KEY }}}} is supported, got \"{}\"", expr.trim()))?;
            out += before;
            out += &self.db.var(key)?.ok_or_else(|| anyhow!("variable \"{key}\" is not set"))?;
            rest = after;
        }
        Ok(out + rest)
    }

    fn command(&self, job: &Job, sh: &str, env: Vec<(String, String)>) -> Command {
        let mut c = Command::new("bash");
        c.args(["-eo", "pipefail", "-c", sh]).current_dir(&job.dir).env_remove("CRONFLOW_PASSWORD").envs(env)
            .stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped()).process_group(0).kill_on_drop(true);
        c
    }

    pub fn log_path(&self, job: &str, run: i64, task: &str, attempt: i64) -> PathBuf {
        self.root.join(format!("data/logs/{job}/{run}/{task}/{attempt}.log"))
    }

    async fn execute(&self, job: &Job, run: &Run, task: &str, attempt: i64, stop: oneshot::Receiver<()>) -> Result<i32> {
        let path = self.log_path(&job.id, run.id, task, attempt);
        fs::create_dir_all(path.parent().unwrap())?;
        let log = Log { file: tokio::sync::Mutex::new(tokio::fs::File::create(path).await?), secrets: self.db.secrets()?, tz: job.tz };
        let res = self.spawn(job, run, task, attempt, stop, &log).await;
        log.line(&match &res { Ok(c) => format!("Exited with code {c}"), Err(e) => format!("ERROR {e:#}") }).await;
        res
    }

    async fn spawn(&self, job: &Job, run: &Run, task: &str, attempt: i64, stop: oneshot::Receiver<()>, log: &Log) -> Result<i32> {
        let t = &job.f.tasks[task];
        let limit = job.limits(t, &self.cfg()).2;
        log.line(&format!("Attempt {attempt}: {}", t.run.trim())).await;
        let mut child = self.command(job, &t.run, self.env(job, run, Some(task), attempt)?).spawn().context("cannot start bash")?;
        let pid = child.id().unwrap_or(0) as i32;
        let (out, err) = (child.stdout.take().unwrap(), child.stderr.take().unwrap());
        let pump = async { tokio::join!(log.pump(out), log.pump(err)); };
        let wait = async {
            tokio::select! {
                s = child.wait() => {
                    use std::os::unix::process::ExitStatusExt;
                    let s = s?;
                    s.code().ok_or_else(|| anyhow!("killed by signal {}", s.signal().unwrap_or(0)))
                }
                _ = sleep(Duration::from_secs(limit.unwrap_or(0))), if limit.is_some() => {
                    terminate(&mut child, pid).await;
                    Err(anyhow!("timed out after {}s", limit.unwrap_or(0)))
                }
                _ = stop => { terminate(&mut child, pid).await; Err(anyhow!("stopped")) }
            }
        };
        tokio::pin!(pump, wait);
        tokio::select! {
            res = &mut wait => { let _ = timeout(Duration::from_secs(2), pump).await; res } // drain, but don't hang on daemonized children
            _ = &mut pump => wait.await,
        }
    }

    /// Runs the `on:` command for a finished task or run, in the background.
    fn hook(self: &Arc<Self>, job: &Arc<Job>, run: &Run, task: Option<&str>, attempt: i64, state: &str, error: &str) {
        let cfg = self.cfg();
        let pick = |f: fn(&crate::job::Hooks) -> &Option<String>| f(&job.f.on).clone().or_else(|| f(&cfg.on).clone());
        let (name, cmd) = match (task, state) {
            (Some(_), _) => ("task_failure", pick(|h| &h.task_failure)),
            (None, "failed") => ("job_failure", pick(|h| &h.job_failure)),
            _ => ("job_success", pick(|h| &h.job_success)),
        };
        let Some(cmd) = cmd.filter(|c| !c.trim().is_empty()) else { return };
        let env = self.env(job, run, task, attempt).map(|mut e| {
            e.extend([("CRONFLOW_EVENT", name), ("CRONFLOW_STATE", state), ("CRONFLOW_ERROR", error)].map(|(k, v)| (k.to_string(), v.to_string())));
            e
        });
        let (app, job, id, task) = (self.clone(), job.clone(), run.id, task.map(String::from));
        tokio::spawn(async move {
            let res = async {
                let out = timeout(Duration::from_secs(60), app.command(&job, &cmd, env?).output()).await.context("timed out after 60s")??;
                let text = mask(String::from_utf8_lossy(&[out.stdout, out.stderr].concat()).into(), &app.db.secrets()?);
                // Errors come last, so keep the end.
                let text: String = text.chars().skip(text.chars().count().saturating_sub(1500)).collect();
                ensure!(out.status.success(), "{}: {}", out.status, text.trim());
                Ok::<_, anyhow::Error>(text.trim().to_string())
            }.await;
            let (event, detail) = match res { Ok(t) => (format!("on.{name} ok"), t), Err(e) => (format!("on.{name} failed"), format!("{e:#}")) };
            app.db.event(&job.id, Some(id), task.as_deref(), &event, &detail);
        });
    }

    fn stop_task(&self, run: i64, task: &str) {
        if let Some(tx) = self.running.lock().unwrap().get_mut(&(run, task.to_string())).and_then(Option::take) { let _ = tx.send(()); }
    }

    /// Resets tasks so they run again. `task: None` clears the whole run.
    pub fn clear(&self, run_id: i64, task: Option<&str>, downstream: bool) -> Result<()> {
        let job = self.job(&self.run(run_id)?.job_id)?;
        let ids = match task {
            None => job.order.clone(),
            Some(t) if !job.f.tasks.contains_key(t) => bail!("Task \"{t}\" is no longer in the job file"),
            Some(t) if downstream => job.downstream(t),
            Some(t) => vec![t.to_string()],
        };
        {
            let mut c = self.db.lock();
            let tx = c.transaction()?;
            for t in &ids {
                tx.execute("INSERT INTO tasks(run_id, task_id) VALUES(?,?) ON CONFLICT DO UPDATE SET
                    state='pending', base_try=try, started_at=NULL, ended_at=NULL, retry_at=NULL, exit_code=NULL", params![run_id, t])?;
            }
            // Back through the queue so max_active_runs still holds.
            tx.execute("UPDATE runs SET state='queued', started_at=NULL, ended_at=NULL WHERE id=? AND state<>'running'", [run_id])?;
            tx.commit()?;
        }
        for t in &ids { self.stop_task(run_id, t); }
        self.db.event(&job.id, Some(run_id), task, "clear", &ids.join(", "));
        self.wake.notify_one();
        Ok(())
    }

    pub fn mark(&self, run_id: i64, task: Option<&str>, state: &str) -> Result<()> {
        ensure!(matches!(state, "success" | "failed"), "state must be success or failed");
        let run = self.run(run_id)?;
        if let Some(t) = task {
            let n = self.db.exec("UPDATE tasks SET state=?, ended_at=COALESCE(ended_at, ?), retry_at=NULL WHERE run_id=? AND task_id=?", params![state, now(), run_id, t])?;
            ensure!(n > 0, "Task \"{t}\" is not part of run {run_id}");
            self.stop_task(run_id, t);
            // Tasks that were only blocked by this one get another chance.
            let mut unblocked = 0;
            if state == "success" && let Ok(job) = self.job(&run.job_id) && job.f.tasks.contains_key(t) {
                for d in job.downstream(t) {
                    unblocked += self.db.exec("UPDATE tasks SET state='pending', ended_at=NULL WHERE run_id=? AND task_id=? AND state='upstream_failed'", params![run_id, d])?;
                }
            }
            // The scheduler works out the run's new state.
            self.db.exec(if unblocked > 0 { "UPDATE runs SET state='queued', started_at=NULL, ended_at=NULL WHERE id=? AND state IN ('success','failed')" }
                else { "UPDATE runs SET state='running', ended_at=NULL WHERE id=? AND state IN ('success','failed')" }, [run_id])?;
        } else {
            let open: Vec<String> = self.db.rows("SELECT task_id FROM tasks WHERE run_id=? AND state='running'", [run_id])?
                .iter().filter_map(|r| r["task_id"].as_str().map(String::from)).collect();
            {
                let mut c = self.db.lock();
                let tx = c.transaction()?;
                tx.execute("UPDATE tasks SET ended_at=COALESCE(ended_at, ?1), retry_at=NULL, state=CASE
                    WHEN ?2='success' THEN 'success' WHEN state='running' THEN 'failed' ELSE 'skipped' END
                    WHERE run_id=?3 AND (?2='success' OR state IN ('pending','queued','running','up_for_retry'))", params![now(), state, run_id])?;
                tx.execute("UPDATE runs SET state=?, ended_at=COALESCE(ended_at, ?) WHERE id=?", params![state, now(), run_id])?;
                tx.commit()?;
            }
            for t in open { self.stop_task(run_id, &t); }
        }
        self.db.event(&run.job_id, Some(run_id), task, &format!("mark {state}"), "");
        self.wake.notify_one();
        Ok(())
    }

    pub fn pause(&self, id: &str, paused: bool) -> Result<()> {
        let job = self.job(id)?;
        // Resuming starts from the next slot instead of replaying the pause.
        self.db.exec("UPDATE jobs SET paused=?1, next_run=CASE WHEN ?1 THEN next_run ELSE ?2 END WHERE id=?3", params![paused, job.next_after(now()), id])?;
        self.db.event(id, None, None, if paused { "pause" } else { "resume" }, "");
        Ok(())
    }

    /// Deletes runs, XComs and logs. The YAML file is never touched.
    pub fn delete_history(&self, id: &str) -> Result<()> {
        self.job(id)?;
        let live = self.db.rows("SELECT id FROM runs WHERE job_id=? AND state IN ('queued','running')", [id])?;
        ensure!(live.is_empty(), "\"{id}\" has active runs. Mark them as failed first");
        self.db.exec("DELETE FROM runs WHERE job_id=?", [id])?;
        self.db.exec("DELETE FROM events WHERE job_id=?", [id])?;
        let logs = self.root.join("data/logs").join(id);
        if logs.exists() { fs::remove_dir_all(logs)?; }
        self.db.event(id, None, None, "delete history", "");
        Ok(())
    }

    pub async fn shutdown(&self) {
        self.stopping.store(true, Ordering::SeqCst);
        for tx in self.running.lock().unwrap().values_mut().filter_map(Option::take) { let _ = tx.send(()); }
        for _ in 0..80 {
            if self.running.lock().unwrap().is_empty() { return; }
            sleep(Duration::from_millis(100)).await;
        }
    }
}

fn row_to_run(r: &rusqlite::Row) -> rusqlite::Result<Run> {
    Ok(Run { id: r.get(0)?, job_id: r.get(1)?, kind: r.get(2)?, logical: r.get(3)?, conf: r.get(4)? })
}

/// SIGTERM to the whole process group, SIGKILL after 5 seconds.
async fn terminate(child: &mut tokio::process::Child, pid: i32) {
    if pid <= 0 { return; }
    unsafe { libc::kill(-pid, libc::SIGTERM) };
    let _ = timeout(Duration::from_secs(5), child.wait()).await;
    unsafe { libc::kill(-pid, libc::SIGKILL) };
    let _ = child.wait().await;
}

fn mask(mut s: String, secrets: &[String]) -> String {
    for k in secrets { if s.contains(k.as_str()) { s = s.replace(k.as_str(), "***"); } }
    s
}

struct Log { file: tokio::sync::Mutex<tokio::fs::File>, secrets: Vec<String>, tz: chrono_tz::Tz }

impl Log {
    async fn line(&self, s: &str) {
        let line = format!("[{}] {}\n", iso(now(), self.tz).format("%Y-%m-%d %H:%M:%S"), mask(s.into(), &self.secrets));
        let mut f = self.file.lock().await;
        let _ = f.write_all(line.as_bytes()).await;
        let _ = f.flush().await;
    }
    async fn pump(&self, src: impl AsyncRead + Unpin) {
        let (mut r, mut buf) = (BufReader::new(src), vec![]);
        while matches!(r.read_until(b'\n', &mut buf).await, Ok(n) if n > 0) {
            self.line(String::from_utf8_lossy(&buf).trim_end_matches(['\n', '\r'])).await;
            buf.clear();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trigger_rules() {
        use Decision as D;
        for (rule, parents, want) in [
            (Rule::AllSuccess, &[][..], D::Run),
            (Rule::AllSuccess, &["success", "running"], D::Wait),
            (Rule::AllSuccess, &["success", "success"], D::Run),
            (Rule::AllSuccess, &["failed", "running"], D::UpstreamFailed),
            (Rule::AllSuccess, &["success", "skipped"], D::Skip),
            (Rule::NoneFailed, &["success", "skipped"], D::Run),
            (Rule::NoneFailed, &["skipped", "up_for_retry"], D::Wait),
            (Rule::AllDone, &["failed", "success"], D::Run),
            (Rule::AllDone, &["failed", "running"], D::Wait),
            (Rule::OneFailed, &["running", "upstream_failed"], D::Run),
            (Rule::OneFailed, &["success", "success"], D::Skip),
        ] { assert_eq!(decide(rule, parents), want, "{rule:?} {parents:?}"); }
    }

    fn app(name: &str, yaml: &str) -> Arc<App> {
        let root = std::env::temp_dir().join(format!("cronflow-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(root.join("jobs")).unwrap();
        fs::write(root.join("jobs/j.yaml"), yaml).unwrap();
        App::open(root).unwrap()
    }
    fn states(app: &App, run: i64) -> String {
        let rows = app.db.rows("SELECT task_id || '=' || state AS s FROM tasks WHERE run_id=? ORDER BY task_id", [run]).unwrap();
        rows.iter().map(|r| r["s"].as_str().unwrap()).collect::<Vec<_>>().join(" ")
    }
    async fn settle(app: &Arc<App>, run: i64) -> String {
        for _ in 0..400 {
            app.tick().unwrap();
            let s = app.db.rows("SELECT state FROM runs WHERE id=?", [run]).unwrap()[0]["state"].as_str().unwrap().to_string();
            if s == "success" || s == "failed" { return s; }
            sleep(Duration::from_millis(25)).await;
        }
        panic!("run did not finish: {}", states(app, run));
    }

    #[tokio::test]
    async fn retry_fail_mark_and_clear() {
        let app = app("flow", "
on: {task_failure: 'echo \"hook $CRONFLOW_TASK $CRONFLOW_ERROR\"'}
tasks:
  a: {run: 'test $CRONFLOW_TRY -ge 2', retries: 1, retry_delay: 0}
  b: {run: 'test -f ok', depends_on: a}
  c: {run: 'exit 0', depends_on: b}
  d: {run: 'exit 99', depends_on: a}
  e: {run: 'exit 0', depends_on: d}
");
        let job = app.job("j").unwrap();
        let run = app.create_run(&job, "manual", now(), None).unwrap();
        assert_eq!(settle(&app, run).await, "failed");
        assert_eq!(states(&app, run), "a=success b=failed c=upstream_failed d=skipped e=skipped");
        sleep(Duration::from_millis(300)).await;
        let hooks = app.db.rows("SELECT detail FROM events WHERE event='on.task_failure ok'", []).unwrap();
        assert_eq!(hooks.len(), 1);
        assert_eq!(hooks[0]["detail"], "hook b exit code 1");

        app.mark(run, Some("b"), "success").unwrap();
        assert_eq!(settle(&app, run).await, "success");
        assert_eq!(states(&app, run), "a=success b=success c=success d=skipped e=skipped");

        app.clear(run, Some("b"), true).unwrap();
        assert_eq!(settle(&app, run).await, "failed");
        fs::write(app.root.join("jobs/ok"), "").unwrap();
        app.clear(run, Some("b"), true).unwrap();
        assert_eq!(settle(&app, run).await, "success");
        fs::remove_dir_all(&app.root).unwrap();
    }

    #[tokio::test]
    async fn timeout_stop_and_secret_masking() {
        let app = app("stop", "
env: {TOKEN: '{{ var.token }}'}
tasks:
  slow: {run: 'echo token=$TOKEN; sleep 30', timeout: 1}
");
        app.db.set_var("token", Some("s3cr3t-value"), "", true).unwrap();
        let job = app.job("j").unwrap();
        let run = app.create_run(&job, "manual", now(), None).unwrap();
        assert_eq!(settle(&app, run).await, "failed");
        let log = fs::read_to_string(app.log_path("j", run, "slow", 1)).unwrap();
        assert!(log.contains("token=***") && log.contains("timed out after 1s") && !log.contains("s3cr3t"), "{log}");

        let run = app.create_run(&job, "manual", now(), None).unwrap();
        app.tick().unwrap();
        sleep(Duration::from_millis(200)).await;
        app.mark(run, None, "failed").unwrap();
        for _ in 0..100 { if app.running.lock().unwrap().is_empty() { break; } sleep(Duration::from_millis(50)).await; }
        assert!(app.running.lock().unwrap().is_empty());
        assert_eq!(states(&app, run), "slow=failed");
        fs::remove_dir_all(&app.root).unwrap();
    }

    #[tokio::test]
    async fn missed_slots_run_once_unless_catchup() {
        for (catchup, want) in [(false, 1), (true, 5)] {
            let app = app(&format!("miss-{catchup}"), &format!("schedule: '* * * * *'\ncatchup: {catchup}\ntasks: {{a: {{run: 'true'}}}}"));
            let job = app.job("j").unwrap();
            let t0 = 1_800_000_000_000; // on a minute boundary
            app.schedule(&job, t0).unwrap();
            for _ in 0..10 { app.schedule(&job, t0 + 5 * 60_000 + 10).unwrap(); }
            let runs = app.db.rows("SELECT logical_date FROM runs ORDER BY id DESC", []).unwrap();
            assert_eq!(runs.len(), want);
            assert_eq!(runs[0]["logical_date"], t0 + 5 * 60_000);
            fs::remove_dir_all(&app.root).unwrap();
        }
    }
}
