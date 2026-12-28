//! SQLite storage. Every timestamp is unix milliseconds.
use aes_gcm::{Aes256Gcm, Key, KeyInit, aead::{Aead, Generate, Nonce}};
use anyhow::{Context, Result, anyhow, ensure};
use base64::{Engine, engine::general_purpose::STANDARD as B64};
use rusqlite::{Connection, OptionalExtension, Params, params, types::ValueRef};
use serde_json::{Map, Value, json};
use std::{fs, io::Write, os::unix::fs::OpenOptionsExt, path::Path, sync::{Mutex, MutexGuard}, time::Duration};

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS jobs(id TEXT PRIMARY KEY, paused INTEGER NOT NULL DEFAULT 0, schedule TEXT NOT NULL, next_run INTEGER);
CREATE TABLE IF NOT EXISTS runs(
  id INTEGER PRIMARY KEY AUTOINCREMENT, job_id TEXT NOT NULL, kind TEXT NOT NULL, logical_date INTEGER NOT NULL,
  state TEXT NOT NULL, conf TEXT, queued_at INTEGER NOT NULL, started_at INTEGER, ended_at INTEGER);
CREATE UNIQUE INDEX IF NOT EXISTS runs_once ON runs(job_id, logical_date) WHERE kind = 'scheduled';
CREATE INDEX IF NOT EXISTS runs_job ON runs(job_id, state);
CREATE INDEX IF NOT EXISTS runs_state ON runs(state);
CREATE INDEX IF NOT EXISTS runs_date ON runs(logical_date);
CREATE TABLE IF NOT EXISTS tasks(
  run_id INTEGER NOT NULL REFERENCES runs(id) ON DELETE CASCADE, task_id TEXT NOT NULL, state TEXT NOT NULL DEFAULT 'pending',
  try INTEGER NOT NULL DEFAULT 0, base_try INTEGER NOT NULL DEFAULT 0,
  started_at INTEGER, ended_at INTEGER, retry_at INTEGER, exit_code INTEGER, PRIMARY KEY(run_id, task_id));
CREATE INDEX IF NOT EXISTS tasks_state ON tasks(state);
CREATE TABLE IF NOT EXISTS xcoms(
  run_id INTEGER NOT NULL REFERENCES runs(id) ON DELETE CASCADE, task_id TEXT NOT NULL, key TEXT NOT NULL,
  value TEXT NOT NULL, created_at INTEGER NOT NULL, PRIMARY KEY(run_id, task_id, key));
CREATE TABLE IF NOT EXISTS variables(
  key TEXT PRIMARY KEY, value TEXT NOT NULL, description TEXT NOT NULL DEFAULT '', encrypted INTEGER NOT NULL DEFAULT 0, updated_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS events(
  id INTEGER PRIMARY KEY AUTOINCREMENT, at INTEGER NOT NULL, job_id TEXT, run_id INTEGER, task_id TEXT, event TEXT NOT NULL, detail TEXT);
CREATE INDEX IF NOT EXISTS events_job ON events(job_id, id);
";

pub fn now() -> i64 { chrono::Utc::now().timestamp_millis() }

pub struct Db { conn: Mutex<Connection>, key: Key<Aes256Gcm> }

impl Db {
    pub fn open(root: &Path) -> Result<Db> {
        let dir = root.join("data");
        fs::create_dir_all(&dir)?;
        let conn = Connection::open(dir.join("cronflow.db"))?;
        conn.busy_timeout(Duration::from_secs(10))?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.pragma_update(None, "foreign_keys", true)?;
        conn.execute_batch(SCHEMA)?;
        Ok(Db { conn: Mutex::new(conn), key: load_key(&dir)? })
    }

    // ponytail: one connection behind a lock; use a pool if queries ever get slow enough to queue
    pub fn lock(&self) -> MutexGuard<'_, Connection> { self.conn.lock().unwrap_or_else(|e| e.into_inner()) }

    pub fn exec(&self, sql: &str, p: impl Params) -> Result<usize> { Ok(self.lock().prepare_cached(sql)?.execute(p)?) }

    /// Runs a query and returns each row as a JSON object keyed by column name.
    pub fn rows(&self, sql: &str, p: impl Params) -> Result<Vec<Value>> {
        let conn = self.lock();
        let mut st = conn.prepare_cached(sql)?;
        let cols: Vec<String> = st.column_names().map(|s| s.to_string()).collect();
        let rows = st.query_map(p, |r| {
            let mut m = Map::new();
            for (i, c) in cols.iter().enumerate() {
                m.insert(c.clone(), match r.get_ref(i)? {
                    ValueRef::Null => Value::Null,
                    ValueRef::Integer(n) => json!(n),
                    ValueRef::Real(n) => json!(n),
                    ValueRef::Text(t) | ValueRef::Blob(t) => json!(String::from_utf8_lossy(t)),
                });
            }
            Ok(Value::Object(m))
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub fn event(&self, job: &str, run: Option<i64>, task: Option<&str>, event: &str, detail: &str) {
        let r = self.exec("INSERT INTO events(at, job_id, run_id, task_id, event, detail) VALUES(?,?,?,?,?,?)",
            params![now(), job, run, task, event, detail]);
        if let Err(e) = r { eprintln!("event log: {e:#}"); }
    }

    pub fn var(&self, key: &str) -> Result<Option<String>> {
        let row: Option<(String, bool)> = self.lock()
            .query_row("SELECT value, encrypted FROM variables WHERE key = ?", [key], |r| Ok((r.get(0)?, r.get(1)?))).optional()?;
        row.map(|(v, enc)| if enc { self.decrypt(&v).with_context(|| format!("variable \"{key}\"")) } else { Ok(v) }).transpose()
    }

    /// `value: None` keeps the stored value, so a secret can be re-described without retyping it.
    pub fn set_var(&self, key: &str, value: Option<&str>, description: &str, encrypted: bool) -> Result<()> {
        ensure!(!key.is_empty() && key.chars().all(|c| c.is_ascii_alphanumeric() || "_-.".contains(c)),
            "Key can only contain letters, digits, _ - and .");
        let plain = match value { Some(v) => v.to_string(), None => self.var(key)?.ok_or_else(|| anyhow!("Enter a value"))? };
        let stored = if encrypted { self.encrypt(&plain)? } else { plain };
        self.exec("INSERT INTO variables(key, value, description, encrypted, updated_at) VALUES(?1,?2,?3,?4,?5)
                   ON CONFLICT(key) DO UPDATE SET value=?2, description=?3, encrypted=?4, updated_at=?5",
            params![key, stored, description, encrypted, now()])?;
        Ok(())
    }

    /// Plain text of every encrypted variable, for masking logs. Longest first so substrings don't leak.
    pub fn secrets(&self) -> Result<Vec<String>> {
        let stored: Vec<String> = self.lock().prepare_cached("SELECT value FROM variables WHERE encrypted = 1")?
            .query_map([], |r| r.get(0))?.collect::<rusqlite::Result<_>>()?;
        let mut out: Vec<String> = stored.iter().filter_map(|v| self.decrypt(v).ok())
            .flat_map(|s| s.lines().map(|l| l.trim().to_string()).collect::<Vec<_>>()).filter(|l| l.len() >= 4).collect();
        out.sort_by_key(|s| std::cmp::Reverse(s.len()));
        Ok(out)
    }

    fn encrypt(&self, plain: &str) -> Result<String> {
        let nonce = Nonce::<Aes256Gcm>::generate();
        let sealed = Aes256Gcm::new(&self.key).encrypt(&nonce, plain.as_bytes()).map_err(|_| anyhow!("encryption failed"))?;
        Ok(B64.encode([nonce.as_slice(), &sealed].concat()))
    }

    fn decrypt(&self, stored: &str) -> Result<String> {
        let raw = B64.decode(stored)?;
        ensure!(raw.len() > 12, "stored value is corrupt");
        let nonce = Nonce::<Aes256Gcm>::try_from(&raw[..12]).map_err(|_| anyhow!("bad nonce"))?;
        let plain = Aes256Gcm::new(&self.key).decrypt(&nonce, &raw[12..])
            .map_err(|_| anyhow!("cannot decrypt: data/secret.key does not match the key it was saved with"))?;
        Ok(String::from_utf8(plain)?)
    }
}

/// Key from CRONFLOW_SECRET_KEY (base64, 32 bytes) or data/secret.key, created on first use.
fn load_key(dir: &Path) -> Result<Key<Aes256Gcm>> {
    let path = dir.join("secret.key");
    let text = match std::env::var("CRONFLOW_SECRET_KEY") {
        Ok(k) => k,
        Err(_) => {
            if !path.exists() {
                let key = B64.encode(Key::<Aes256Gcm>::generate());
                // create_new: if another process won the race, use its key
                if let Ok(mut f) = fs::OpenOptions::new().write(true).create_new(true).mode(0o600).open(&path) { f.write_all(key.as_bytes())?; }
            }
            fs::read_to_string(&path)?
        }
    };
    let raw = B64.decode(text.trim()).context("secret key is not valid base64")?;
    Key::<Aes256Gcm>::try_from(raw.as_slice()).map_err(|_| anyhow!("secret key must be 32 bytes, base64 encoded"))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn encrypted_variables_round_trip() {
        let dir = std::env::temp_dir().join(format!("cronflow-db-{}", std::process::id()));
        let db = Db::open(&dir).unwrap();
        db.set_var("token", Some("hunter22"), "", true).unwrap();
        db.set_var("token", None, "new description", true).unwrap();
        assert_eq!(db.var("token").unwrap().as_deref(), Some("hunter22"));
        assert_eq!(db.secrets().unwrap(), ["hunter22"]);
        let raw = db.rows("SELECT value, description FROM variables", []).unwrap();
        assert!(!raw[0]["value"].as_str().unwrap().contains("hunter22"));
        assert_eq!(raw[0]["description"], "new description");
        assert!(db.set_var("bad key", Some("x"), "", false).is_err());
        fs::remove_dir_all(dir).unwrap();
    }
}
