# cronflow

Scheduler ala Airflow yang ringan: satu binary Rust, SQLite, UI bawaan. Job ditulis di YAML, dan tiap task menjalankan program apa saja (bash, Python, Go, dan lainnya).

```bash
cargo build --release
./target/release/cronflow check   # validasi semua job
./target/release/cronflow serve   # http://127.0.0.1:8080
```

Jalankan dari folder project ini, atau set `CRONFLOW_HOME`. Butuh `bash` (macOS/Linux).

## Struktur

```
cronflow.yaml        config dan env pusat
jobs/nama.yaml       job satu file
jobs/nama/job.yaml   job dengan script sendiri di folder yang sama
shared/              kode bersama, otomatis ada di PATH dan PYTHONPATH
data/                database, log, dan secret.key (jangan di-commit, tapi backup)
```

Perubahan YAML terbaca otomatis dalam beberapa detik. Job yang salah tulis tampil sebagai error di halaman utama.

## Menulis job

```yaml
description: Laporan harian
schedule: "0 7 * * *"        # cron atau @daily; hapus kalau hanya manual
timezone: Asia/Jakarta       # default dari cronflow.yaml
max_active_runs: 1
catchup: false               # true: jalankan semua jadwal yang terlewat saat server mati
env:
  DB_PASSWORD: "{{ var.db_password }}"
defaults: {retries: 2, retry_delay: 1m, timeout: 30m}
on:
  task_failure: slack.py     # juga ada job_failure dan job_success; "" untuk mematikan

tasks:
  extract:
    run: python3 extract.py
  load:
    run: go run load.go
    depends_on: extract      # atau [a, b]
  cleanup:
    run: rm -rf tmp
    depends_on: load
    trigger_rule: all_done
```

- `trigger_rule`: `all_success` (default), `none_failed`, `all_done`, `one_failed`.
- Exit code `99` berarti task di-skip. Pakai ini untuk percabangan.
- `run` dijalankan dengan `bash -eo pipefail` di folder tempat file YAML berada.
- Run dianggap gagal kalau ada task yang gagal, walaupun task cleanup setelahnya sukses.

## Dari dalam task

```bash
cronflow xcom push total 42
cronflow xcom pull total --task extract
cronflow xcom pull total --job job_lain
cronflow var get region
cronflow wait job_lain [task] --same-day    # tunggu job lain sukses
```

Di Python: `import cronflow`, lalu `cronflow.xcom_push("rows", rows)`. Lihat `jobs/example_report`.

Env yang tersedia: `CRONFLOW_JOB`, `CRONFLOW_TASK`, `CRONFLOW_RUN_ID`, `CRONFLOW_TRY`, `CRONFLOW_DS` (tanggal), `CRONFLOW_LOGICAL_DATE`, `CRONFLOW_CONF` (JSON dari tombol Trigger), `CRONFLOW_HOME`, `CRONFLOW_SHARED`, `CRONFLOW_URL`. Hook `on:` juga mendapat `CRONFLOW_EVENT`, `CRONFLOW_STATE`, `CRONFLOW_ERROR`.

Untuk notifikasi Slack, tambahkan variabel `slack_webhook_url` di UI dan centang Encrypt.

## Keamanan

Default hanya bisa diakses dari komputer sendiri. Sebelum mengubah `host`, set env `CRONFLOW_PASSWORD` (username bebas) dan pasang HTTPS di depannya. Variabel terenkripsi memakai AES-256-GCM dengan kunci di `data/secret.key` atau env `CRONFLOW_SECRET_KEY`. Kalau kunci hilang, isinya tidak bisa dibaca lagi.
