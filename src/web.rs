//! JSON API plus the embedded UI.
use crate::{db::now, engine::App};
use anyhow::{Context, Result, anyhow, ensure};
use axum::{
    Json, Router,
    body::Body,
    extract::{Path, Query, Request, State},
    http::{HeaderMap, Method, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{delete, get, post, put},
};
use base64::{Engine, engine::general_purpose::STANDARD as B64};
use rusqlite::params;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{collections::HashMap, io::{Read, Seek, SeekFrom}, path::PathBuf, sync::Arc};

type S = State<Arc<App>>;
type Api = Result<Json<Value>, Error>;

pub struct Error(anyhow::Error);
impl<E: Into<anyhow::Error>> From<E> for Error { fn from(e: E) -> Self { Error(e.into()) } }
impl IntoResponse for Error {
    fn into_response(self) -> Response { (StatusCode::BAD_REQUEST, Json(json!({"error": format!("{:#}", self.0)}))).into_response() }
}
fn ok() -> Api { Ok(Json(json!({"ok": true}))) }

#[tokio::main]
pub async fn serve(root: PathBuf) -> Result<()> {
    let app = App::open(root)?;
    let cfg = app.cfg();
    let asset = |mime: &'static str, body: &'static [u8]| get(move || async move { ([(header::CONTENT_TYPE, mime), (header::CACHE_CONTROL, "no-cache")], body) });
    let router = Router::new()
        .route("/", asset("text/html; charset=utf-8", include_bytes!("../ui/index.html")))
        .route("/app.js", asset("text/javascript", include_bytes!("../ui/app.js")))
        .route("/preact.js", asset("text/javascript", include_bytes!("../ui/preact.js")))
        .route("/style.css", asset("text/css", include_bytes!("../ui/style.css")))
        .route("/archivo.woff2", asset("font/woff2", include_bytes!("../ui/archivo.woff2")))
        .route("/api/jobs", get(jobs))
        .route("/api/jobs/{id}", get(job).delete(delete_history))
        .route("/api/jobs/{id}/calendar", get(calendar))
        .route("/api/jobs/{id}/trigger", post(trigger))
        .route("/api/jobs/{id}/pause", post(pause))
        .route("/api/runs/{run}/clear", post(clear))
        .route("/api/runs/{run}/mark", post(mark))
        .route("/api/runs/{run}/log/{task}/{try}", get(log))
        .route("/api/events", get(events))
        .route("/api/xcoms", get(xcoms))
        .route("/api/xcoms/{run}/{task}/{key}", delete(delete_xcom))
        .route("/api/variables", get(variables))
        .route("/api/variables/{key}", put(set_variable).delete(delete_variable))
        .route("/api/config", get(config))
        .layer(middleware::from_fn(guard))
        .with_state(app.clone());

    let addr = format!("{}:{}", cfg.host, cfg.port);
    let listener = tokio::net::TcpListener::bind(&addr).await.with_context(|| format!("cannot listen on {addr}"))?;
    println!("cronflow is running at {} ({} jobs)", cfg.url(), app.jobs.read().unwrap().len());
    for (path, e) in app.errors.read().unwrap().iter() { eprintln!("error in {path}: {e}"); }
    if password().is_none() && !["127.0.0.1", "localhost", "::1"].contains(&cfg.host.as_str()) {
        eprintln!("WARNING: listening on {} without a password. Set CRONFLOW_PASSWORD.", cfg.host);
    }
    let scheduler = tokio::spawn(app.clone().run_loop());
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        r = axum::serve(listener, router) => r?,
        r = scheduler => r?,
        _ = tokio::signal::ctrl_c() => {}
        _ = term.recv() => {}
    }
    println!("stopping");
    app.shutdown().await;
    Ok(())
}

fn password() -> Option<String> { std::env::var("CRONFLOW_PASSWORD").ok().filter(|p| !p.is_empty()) }

/// Optional basic auth (any user name), and a custom header on writes so other sites can't post here.
async fn guard(headers: HeaderMap, req: Request, next: Next) -> Response {
    if let Some(want) = password() {
        let given = headers.get(header::AUTHORIZATION).and_then(|h| h.to_str().ok()).and_then(|h| h.strip_prefix("Basic "))
            .and_then(|b| B64.decode(b).ok()).and_then(|b| String::from_utf8(b).ok()).and_then(|s| s.split_once(':').map(|p| p.1.to_string())).unwrap_or_default();
        let same = given.len() == want.len() && given.bytes().zip(want.bytes()).fold(0, |a, (x, y)| a | (x ^ y)) == 0;
        if !same { return (StatusCode::UNAUTHORIZED, [(header::WWW_AUTHENTICATE, "Basic realm=\"cronflow\"")], "Password required").into_response(); }
    }
    if req.method() != Method::GET && !headers.contains_key("x-cronflow") { return (StatusCode::FORBIDDEN, "Missing x-cronflow header").into_response(); }
    next.run(req).await
}

async fn jobs(State(app): S) -> Api {
    let (cfg, t) = (app.cfg(), now());
    let half_day = 12 * 3_600_000;
    let mut meta: HashMap<String, Value> = by_job(app.db.rows("SELECT id AS job_id, paused, next_run FROM jobs", [])?);
    let mut counts: HashMap<String, Value> = by_job(app.db.rows(
        "SELECT job_id, SUM(state='queued') queued, SUM(state='running') running, SUM(state='success') success, SUM(state='failed') failed FROM runs GROUP BY job_id", [])?);
    let mut last: HashMap<String, Value> = by_job(app.db.rows(
        "SELECT r.*, (SELECT json_group_object(state, n) FROM (SELECT state, COUNT(*) n FROM tasks WHERE run_id = r.id GROUP BY state)) tasks
         FROM runs r WHERE id IN (SELECT MAX(id) FROM runs GROUP BY job_id)", [])?);
    let mut upcoming = vec![];
    let list: Vec<Value> = app.jobs.read().unwrap().values().map(|j| {
        let mut v = j.json(&cfg);
        let m = meta.remove(&j.id).unwrap_or_default();
        if m["paused"] == 0 {
            let mut next = m["next_run"].as_i64();
            for _ in 0..150 {
                let Some(n) = next.filter(|n| *n < t + half_day) else { break };
                upcoming.push(json!([j.id, n]));
                next = j.next_after(n);
            }
        }
        for k in ["yaml", "tasks"] { v.as_object_mut().unwrap().remove(k); }
        v["paused"] = json!(m["paused"] == 1);
        v["next_run"] = if m["paused"] == 1 { Value::Null } else { m["next_run"].clone() };
        v["counts"] = counts.remove(&j.id).unwrap_or(json!({}));
        v["last"] = last.remove(&j.id).unwrap_or(Value::Null);
        if let Some(s) = v["last"]["tasks"].as_str() { v["last"]["tasks"] = serde_json::from_str(s).unwrap_or_default(); }
        v
    }).collect();
    let past = app.db.rows("SELECT id, job_id, state, logical_date FROM runs WHERE logical_date > ? ORDER BY logical_date DESC LIMIT 3000", [t - half_day])?;
    Ok(Json(json!({"jobs": list, "errors": *app.errors.read().unwrap(), "past": past, "upcoming": upcoming, "now": t, "timezone": cfg.timezone.name()})))
}

fn by_job(rows: Vec<Value>) -> HashMap<String, Value> {
    rows.into_iter().map(|r| (r["job_id"].as_str().unwrap_or("").to_string(), r)).collect()
}

#[derive(Deserialize)]
#[serde(default)]
struct RunFilter { limit: i64, state: String, kind: String, before: i64, run: i64 }
impl Default for RunFilter { fn default() -> Self { RunFilter { limit: 25, state: "".into(), kind: "".into(), before: i64::MAX, run: 0 } } }

async fn job(State(app): S, Path(id): Path<String>, Query(q): Query<RunFilter>) -> Api {
    let j = app.job(&id)?;
    // The run in the URL is always included, even when the filters would hide it.
    let runs = app.db.rows("SELECT * FROM (SELECT * FROM runs WHERE job_id=?1 AND (?2='' OR state=?2) AND (?3='' OR kind=?3) AND logical_date<=?4 ORDER BY logical_date DESC, id DESC LIMIT ?5)
        UNION SELECT * FROM runs WHERE job_id=?1 AND id=?6 ORDER BY logical_date, id", params![id, q.state, q.kind, q.before, q.limit.clamp(1, 365), q.run])?;
    let ids = Value::Array(runs.iter().map(|r| r["id"].clone()).collect()).to_string();
    let tasks = app.db.rows("SELECT * FROM tasks WHERE run_id IN (SELECT value FROM json_each(?))", [ids])?;
    let meta = app.db.rows("SELECT paused, next_run FROM jobs WHERE id=?", [&id])?.pop().unwrap_or_default();
    Ok(Json(json!({"job": j.json(&app.cfg()), "paused": meta["paused"] == 1, "next_run": meta["next_run"], "runs": runs, "tasks": tasks,
        "now": now(), "timezone": app.cfg().timezone.name()})))
}

async fn calendar(State(app): S, Path(id): Path<String>) -> Api {
    // ponytail: groups by today's UTC offset; days before a DST change can be off by an hour
    let offset = crate::job::iso(now(), app.cfg().timezone).format("%:z").to_string();
    let sign = if offset.starts_with('-') { offset } else { format!("+{}", offset.trim_start_matches('+')) };
    Ok(Json(json!(app.db.rows("SELECT date(logical_date/1000, 'unixepoch', ?1) day, COUNT(*) total, SUM(state='failed') failed, SUM(state='success') success
        FROM runs WHERE job_id=?2 AND logical_date > ?3 GROUP BY day", params![sign, id, now() - 371 * 86_400_000])?)))
}

#[derive(Deserialize)]
struct Trigger { conf: Option<Value> }
async fn trigger(State(app): S, Path(id): Path<String>, Json(b): Json<Trigger>) -> Api {
    if let Some(c) = &b.conf { check(c.is_object(), "Config must be a JSON object")?; }
    let conf = b.conf.map(|c| c.to_string());
    let run = app.create_run(&*app.job(&id)?, "manual", now(), conf.as_deref())?;
    app.db.event(&id, Some(run), None, "trigger", conf.as_deref().unwrap_or(""));
    app.wake.notify_one();
    Ok(Json(json!({"run": run})))
}
fn check(ok: bool, msg: &str) -> Result<()> { ensure!(ok, "{msg}"); Ok(()) }

#[derive(Deserialize)]
struct Pause { paused: bool }
async fn pause(State(app): S, Path(id): Path<String>, Json(b): Json<Pause>) -> Api { app.pause(&id, b.paused)?; ok() }

async fn delete_history(State(app): S, Path(id): Path<String>) -> Api { app.delete_history(&id)?; ok() }

#[derive(Deserialize)]
struct Clear { task: Option<String>, #[serde(default)] downstream: bool }
async fn clear(State(app): S, Path(run): Path<i64>, Json(b): Json<Clear>) -> Api { app.clear(run, b.task.as_deref(), b.downstream)?; ok() }

#[derive(Deserialize)]
struct Mark { task: Option<String>, state: String }
async fn mark(State(app): S, Path(run): Path<i64>, Json(b): Json<Mark>) -> Api { app.mark(run, b.task.as_deref(), &b.state)?; ok() }

#[derive(Deserialize)]
struct LogQuery { offset: Option<u64>, #[serde(default)] download: bool }

/// Log text from `offset`; without one, the last 512 KB. `download` returns the whole file.
async fn log(State(app): S, Path((run, task, attempt)): Path<(i64, String, i64)>, Query(q): Query<LogQuery>) -> Result<Response, Error> {
    let row = app.db.rows("SELECT r.job_id, t.state FROM tasks t JOIN runs r ON r.id = t.run_id WHERE t.run_id=? AND t.task_id=?", params![run, task])?
        .pop().ok_or_else(|| anyhow!("Task not found"))?; // also proves `task` is a real id, not a path
    let path = app.log_path(row["job_id"].as_str().unwrap_or(""), run, &task, attempt);
    if q.download {
        let name = format!("attachment; filename=\"{task}-{run}-{attempt}.log\"");
        return Ok(([(header::CONTENT_TYPE, "text/plain; charset=utf-8".to_string()), (header::CONTENT_DISPOSITION, name)], Body::from(std::fs::read(path)?)).into_response());
    }
    let Ok(mut f) = std::fs::File::open(path) else { return Ok(Json(json!({"text": "", "offset": 0, "missing": true})).into_response()) };
    let from = q.offset.unwrap_or(f.metadata()?.len().saturating_sub(512 * 1024));
    f.seek(SeekFrom::Start(from))?;
    let mut buf = vec![];
    f.read_to_end(&mut buf)?;
    // Only hand out whole lines so a character is never cut in half between polls.
    let end = buf.iter().rposition(|b| *b == b'\n').map_or(0, |i| i + 1);
    Ok(Json(json!({"text": String::from_utf8_lossy(&buf[..end]), "offset": from + end as u64, "cut": q.offset.is_none() && from > 0})).into_response())
}

#[derive(Deserialize)]
struct Scope { job: Option<String>, run: Option<i64>, task: Option<String>, #[serde(default)] q: String, #[serde(default)] page: u32 }

const PAGE_SIZE: u32 = 50; // keep in step with PAGE in ui/app.js

/// One page of `SELECT {cols} FROM {from}`, plus the total number of matching rows.
fn paged(app: &App, cols: &str, from: &str, order: &str, page: u32, p: &[&dyn rusqlite::ToSql]) -> Api {
    let total = app.db.rows(&format!("SELECT COUNT(*) n FROM {from}"), p)?[0]["n"].clone();
    let offset = u64::from(page) * u64::from(PAGE_SIZE);
    let rows = app.db.rows(&format!("SELECT {cols} FROM {from} ORDER BY {order} LIMIT {PAGE_SIZE} OFFSET {offset}"), p)?;
    Ok(Json(json!({"rows": rows, "total": total})))
}

async fn events(State(app): S, Query(q): Query<Scope>) -> Api {
    paged(&app, "*", "events WHERE (?1 IS NULL OR job_id=?1) AND (?2 IS NULL OR run_id=?2) AND (?3 IS NULL OR task_id=?3)", "id DESC",
        q.page, params![q.job, q.run, q.task])
}

async fn xcoms(State(app): S, Query(q): Query<Scope>) -> Api {
    paged(&app, "x.*, r.job_id, r.logical_date", "xcoms x JOIN runs r ON r.id=x.run_id
        WHERE (?1 IS NULL OR r.job_id=?1) AND (?2 IS NULL OR x.run_id=?2) AND (?3 IS NULL OR x.task_id=?3)
        AND instr(lower(r.job_id || ' ' || x.task_id || ' ' || x.key), lower(?4))", "x.created_at DESC, x.run_id DESC, x.task_id, x.key",
        q.page, params![q.job, q.run, q.task, q.q])
}

async fn delete_xcom(State(app): S, Path((run, task, key)): Path<(i64, String, String)>) -> Api {
    app.db.exec("DELETE FROM xcoms WHERE run_id=? AND task_id=? AND key=?", params![run, task, key])?;
    ok()
}

/// Encrypted values never leave the server through the API.
async fn variables(State(app): S) -> Api {
    Ok(Json(json!(app.db.rows("SELECT key, CASE WHEN encrypted THEN NULL ELSE value END value, description, encrypted, updated_at FROM variables ORDER BY key", [])?)))
}

#[derive(Deserialize)]
struct SetVariable { value: Option<String>, #[serde(default)] description: String, #[serde(default)] encrypted: bool, #[serde(default)] create: bool }
async fn set_variable(State(app): S, Path(key): Path<String>, Json(b): Json<SetVariable>) -> Api {
    let old = app.db.rows("SELECT encrypted FROM variables WHERE key=?", [&key])?.pop();
    if b.create { check(old.is_none(), &format!("\"{key}\" already exists"))?; }
    check(b.encrypted || b.value.is_some() || old.is_none_or(|o| o["encrypted"] == 0), "Enter the value again to store it unencrypted")?;
    app.db.set_var(&key, b.value.as_deref(), &b.description, b.encrypted)?;
    ok()
}

async fn delete_variable(State(app): S, Path(key): Path<String>) -> Api { app.db.exec("DELETE FROM variables WHERE key=?", [key])?; ok() }

async fn config(State(app): S) -> Api {
    let c = app.cfg();
    let env: serde_json::Map<String, Value> = c.env.iter().map(|(k, v)| {
        let (up, text) = (k.to_uppercase(), crate::job::scalar(v));
        let hide = !text.contains("{{") && ["SECRET", "TOKEN", "PASS", "KEY", "WEBHOOK", "CREDENTIAL"].iter().any(|w| up.contains(w));
        (k.clone(), if hide { json!("***") } else { json!(text) })
    }).collect();
    Ok(Json(json!({
        "file": app.root.join("cronflow.yaml"),
        "server": {"host": c.host, "port": c.port, "base_url": c.url(), "password": if password().is_some() { "set" } else { "not set" }, "version": env!("CARGO_PKG_VERSION")},
        "scheduler": {"timezone": c.timezone.name(), "parallelism": c.parallelism},
        "defaults": {"retries": c.defaults.retries.unwrap_or(0), "retry_delay": c.defaults.retry_delay.unwrap_or(60), "timeout": c.defaults.timeout},
        "on": {"task_failure": c.on.task_failure, "job_failure": c.on.job_failure, "job_success": c.on.job_success},
        "storage": {"database": app.root.join("data/cronflow.db"), "logs": app.root.join("data/logs"), "jobs": app.root.join("jobs"), "shared": app.root.join("shared")},
        "env": env,
    })))
}
