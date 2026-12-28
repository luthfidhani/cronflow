mod db;
mod engine;
mod job;
mod web;

use anyhow::{Context, Result, anyhow, bail, ensure};
use db::{Db, now};
use rusqlite::{OptionalExtension, params};
use std::{env, io::Read, path::PathBuf, thread, time::Duration};

const HELP: &str = "cronflow - a small workflow scheduler

  cronflow serve                                 start the scheduler and web UI
  cronflow check                                 validate cronflow.yaml and every job file

Inside a task (any language can call these):
  cronflow xcom push KEY [VALUE]                 store a value; reads stdin when VALUE is missing
  cronflow xcom pull KEY [--task T] [--job J] [--default V]
  cronflow var get KEY [--default V]
  cronflow var set KEY [VALUE] [--secret]        reads stdin when VALUE is missing
  cronflow wait JOB [TASK] [--same-day] [--timeout SECS] [--poll SECS]
                                                 block until another job (or task) succeeds for this logical date

The project folder is the current directory, or CRONFLOW_HOME.";

fn main() {
    if let Err(e) = run() { eprintln!("cronflow: {e:#}"); std::process::exit(1); }
}

fn run() -> Result<()> {
    let mut args: Vec<String> = env::args().skip(1).collect();
    let root = match env::var_os("CRONFLOW_HOME") { Some(h) => PathBuf::from(h), None => env::current_dir()? };
    let root = root.canonicalize().with_context(|| root.display().to_string())?;
    let (task, job) = (option(&mut args, "--task")?, option(&mut args, "--job")?);
    let default = option(&mut args, "--default")?;
    let (limit, poll) = (option(&mut args, "--timeout")?, option(&mut args, "--poll")?);
    let (secret, same_day) = (flag(&mut args, "--secret"), flag(&mut args, "--same-day"));
    let words: Vec<&str> = args.iter().map(String::as_str).collect();

    match words[..] {
        ["serve"] => web::serve(root),
        ["check"] => {
            let cfg = job::Config::load(&root)?;
            let (jobs, errors) = job::load_jobs(&root, cfg.timezone);
            for j in jobs.values() { println!("ok    {} ({} tasks)", j.id, j.order.len()); }
            for (path, e) in &errors { println!("error {path}: {e}"); }
            ensure!(errors.is_empty(), "{} job file(s) have errors", errors.len());
            Ok(())
        }
        ["xcom", "push", key, ref rest @ ..] if rest.len() < 2 => {
            Db::open(&root)?.exec("INSERT OR REPLACE INTO xcoms(run_id, task_id, key, value, created_at) VALUES(?,?,?,?,?)",
                params![run_id()?, env::var("CRONFLOW_TASK")?, key, value(rest)?, now()])?;
            Ok(())
        }
        ["xcom", "pull", key] => {
            // Another job: prefer the run with our logical date, otherwise its newest value.
            let found: Option<String> = Db::open(&root)?.lock().query_row(
                "SELECT x.value FROM xcoms x JOIN runs r ON r.id = x.run_id, (SELECT id, logical_date FROM runs WHERE id = ?1) me
                 WHERE x.key = ?2 AND (?3 IS NULL OR x.task_id = ?3) AND CASE WHEN ?4 IS NULL THEN r.id = me.id ELSE r.job_id = ?4 END
                 ORDER BY r.logical_date = me.logical_date DESC, x.created_at DESC LIMIT 1",
                params![run_id()?, key, task, job], |r| r.get(0)).optional()?;
            println!("{}", found.or(default).ok_or_else(|| anyhow!("no xcom \"{key}\""))?);
            Ok(())
        }
        ["var", "get", key] => {
            println!("{}", Db::open(&root)?.var(key)?.or(default).ok_or_else(|| anyhow!("variable \"{key}\" is not set"))?);
            Ok(())
        }
        ["var", "set", key, ref rest @ ..] if rest.len() < 2 => {
            let db = Db::open(&root)?;
            let old = db.rows("SELECT description, encrypted FROM variables WHERE key = ?", [key])?;
            let (desc, enc) = old.first().map(|r| (r["description"].as_str().unwrap_or(""), r["encrypted"] == 1)).unwrap_or(("", false));
            db.set_var(key, Some(&value(rest)?), desc, enc || secret)
        }
        ["wait", other, ref rest @ ..] if rest.len() < 2 => wait(&root, other, rest.first().copied(), same_day,
            limit.as_deref().unwrap_or("3600").parse().context("--timeout")?, poll.as_deref().unwrap_or("15").parse().context("--poll")?),
        ["help" | "--help" | "-h"] | [] => { println!("{HELP}"); Ok(()) }
        _ => bail!("unknown command\n\n{HELP}"),
    }
}

fn wait(root: &std::path::Path, job: &str, task: Option<&str>, same_day: bool, limit: u64, poll: u64) -> Result<()> {
    let (jobs, _) = job::load_jobs(root, job::Config::load(root)?.timezone);
    let target = jobs.get(job).ok_or_else(|| anyhow!("job \"{job}\" not found"))?;
    if let Some(t) = task { ensure!(target.f.tasks.contains_key(t), "job \"{job}\" has no task \"{t}\""); }
    let date = chrono::DateTime::parse_from_rfc3339(&env::var("CRONFLOW_LOGICAL_DATE").context("run this inside a task")?)?;
    let (from, to) = if same_day {
        let midnight = date.date_naive().and_hms_opt(0, 0, 0).unwrap().and_local_timezone(*date.offset()).unwrap().timestamp_millis();
        (midnight, midnight + 86_400_000 - 1)
    } else { (date.timestamp_millis(), date.timestamp_millis()) };
    let (db, start) = (Db::open(root)?, now());
    let name = format!("{job}{} on {}", task.map(|t| format!("/{t}")).unwrap_or_default(), if same_day { date.format("%Y-%m-%d").to_string() } else { date.to_rfc3339() });
    loop {
        let state: Option<String> = db.lock().query_row(
            "SELECT COALESCE((SELECT state FROM tasks WHERE run_id = r.id AND task_id = ?2), CASE WHEN ?2 IS NULL THEN r.state END, 'pending')
             FROM runs r WHERE r.job_id = ?1 AND r.logical_date BETWEEN ?3 AND ?4 ORDER BY r.id DESC LIMIT 1",
            params![job, task, from, to], |r| r.get(0)).optional()?;
        println!("Waiting for {name}: {}", state.as_deref().unwrap_or("no run yet"));
        if state.as_deref() == Some("success") { return Ok(()); }
        ensure!(now() - start < limit as i64 * 1000, "gave up after {limit}s");
        thread::sleep(Duration::from_secs(poll.max(1)));
    }
}

fn run_id() -> Result<i64> { env::var("CRONFLOW_RUN_ID").context("run this inside a task")?.parse().context("CRONFLOW_RUN_ID") }

fn value(rest: &[&str]) -> Result<String> {
    if let Some(v) = rest.first() { return Ok(v.to_string()); }
    let mut s = String::new();
    std::io::stdin().read_to_string(&mut s)?;
    Ok(s.trim_end_matches('\n').into())
}

fn option(args: &mut Vec<String>, name: &str) -> Result<Option<String>> {
    let Some(i) = args.iter().position(|a| a == name) else { return Ok(None) };
    ensure!(i + 1 < args.len(), "{name} needs a value");
    args.remove(i);
    Ok(Some(args.remove(i)))
}

fn flag(args: &mut Vec<String>, name: &str) -> bool {
    let n = args.len();
    args.retain(|a| a != name);
    args.len() < n
}
