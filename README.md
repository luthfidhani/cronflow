# cronflow

A lightweight, Airflow-style scheduler: one Rust binary, SQLite, and a built-in web UI. Jobs are written in YAML, and each task runs any program you like (Bash, Python, Go, and so on).

![Home page: a timeline of past and planned runs above the list of jobs](docs/home.png)

```bash
cargo build --release
./target/release/cronflow check   # validate every job
./target/release/cronflow serve   # http://127.0.0.1:8080
```

Run it from the project folder, or set `CRONFLOW_HOME`. Requires `bash` (macOS or Linux). The bundled examples also use Python 3 and Go.

## Screenshots

Taken with demo data.

**Job graph and run history.** Pick any task to clear it, mark it, or see what blocked it.

![Job page with the run grid on the left and the task graph on the right](docs/graph.png)

**Logs.** One log per attempt, updated live while the task runs.

![Log of a Go task inside the example report job](docs/logs.png)

**Task durations,** in the light theme.

![Line chart with the duration of each task over the last 25 runs](docs/durations.png)

## Layout

```
cronflow.yaml        central config and environment
jobs/name.yaml       a single-file job
jobs/name/job.yaml   a job with its own scripts next to it
shared/              shared code, already on PATH and PYTHONPATH
data/                database, logs and secret.key (don't commit it, do back it up)
```

YAML changes are picked up within a few seconds; only `host` and `port` need a restart. A job file with a mistake is shown as an error on the home page.

## Writing a job

```yaml
description: Daily report
schedule: "0 7 * * *"        # cron or @daily; leave it out for manual-only jobs
timezone: Asia/Jakarta       # defaults to the one in cronflow.yaml
max_active_runs: 1
catchup: false               # true: run every slot missed while the server was down
env:
  DB_PASSWORD: "{{ var.db_password }}"
defaults: {retries: 2, retry_delay: 1m, timeout: 30m}
on:
  task_failure: slack.py     # also job_failure and job_success; "" turns one off

tasks:
  extract:
    run: python3 extract.py
  load:
    run: go run load.go
    depends_on: extract      # or [a, b]
  cleanup:
    run: rm -rf tmp
    depends_on: load
    trigger_rule: all_done
```

- `trigger_rule` is `all_success` (default), `none_failed`, `all_done` or `one_failed`.
- Exit code `99` marks a task as skipped. Use it to branch.
- `run` is executed with `bash -eo pipefail` in the folder that contains the YAML file.
- With `catchup: false`, only the latest missed slot runs after downtime.
- A run fails if any of its tasks failed, even when a later cleanup task succeeds.

## Passing parameters

Set parameters in YAML, read them in your code, and hand the result to the next task:

```yaml
# jobs/sales/job.yaml
schedule: "0 7 * * *"
env:
  REGION: jakarta              # shared by every task in this job
tasks:
  extract:
    run: python3 extract.py --limit 3
    env:
      PARAMS: {min_amount: 100, products: [tea, coffee, honey]}
  report:
    run: python3 report.py
    depends_on: extract
```

```python
# jobs/sales/extract.py
import argparse, json, os
import cronflow

parser = argparse.ArgumentParser()
parser.add_argument("--limit", type=int)
args = parser.parse_args()

region = os.environ["REGION"]
params = json.loads(os.environ["PARAMS"])
params.update(cronflow.conf())     # values entered when triggering win

rows = [{"product": p, "amount": params["min_amount"] + i} for i, p in enumerate(params["products"])][:args.limit]
print(region, rows)
cronflow.xcom_push("rows", rows)
```

```python
# jobs/sales/report.py
import cronflow

rows = cronflow.xcom_pull("rows", task="extract", as_json=True)
print("Total:", sum(r["amount"] for r in rows))
```

| You need | Use |
|---|---|
| A simple value | `env:` on the job or task. It arrives as text, so convert numbers yourself |
| A list or object | `env:` as well. It arrives as JSON |
| A command-line argument | Write it in `run:`, for example `--limit 3` or `--region "$REGION"` |
| A different value for one run | **Trigger** with JSON, then read `cronflow.conf()` or `CRONFLOW_CONF` |
| A password or token | `"{{ var.name }}"` in `env:` (it does not work in `run:`) |

XComs are meant for small values. For large data, write a file or table and pass its path or name.

## Inside a task

```bash
cronflow xcom push total 42
cronflow xcom pull total --task extract
cronflow xcom pull total --job other_job
cronflow var get region
cronflow wait other_job [task] --same-day    # wait until another job succeeds
```

In Python, `import cronflow` and call `cronflow.xcom_push("rows", rows)`. See `jobs/example_report` for a full example.

Every task gets these environment variables: `CRONFLOW_JOB`, `CRONFLOW_TASK`, `CRONFLOW_RUN_ID`, `CRONFLOW_RUN_KIND`, `CRONFLOW_TRY`, `CRONFLOW_DS` (the date), `CRONFLOW_LOGICAL_DATE`, `CRONFLOW_CONF` (JSON entered when triggering), `CRONFLOW_HOME`, `CRONFLOW_SHARED` and `CRONFLOW_URL`. `on:` hooks also get `CRONFLOW_EVENT`, `CRONFLOW_STATE` and `CRONFLOW_ERROR`.

For Slack notifications, add a variable named `slack_webhook_url` in the UI and tick Encrypt.

## Security

By default the server is only reachable from your own machine. Before changing `host`, set the `CRONFLOW_PASSWORD` environment variable (any username works) and put HTTPS in front of it.

Encrypted variables use AES-256-GCM with the key in `data/secret.key`, or in the `CRONFLOW_SECRET_KEY` environment variable. If the key is lost, their values cannot be recovered.
