# CorpTech Enterprise Lakehouse – Medallion Pipeline (team Terabyte Me)

[![CI](https://github.com/Janvetesnik/spark-lakehouse-starter/actions/workflows/ci.yml/badge.svg)](https://github.com/Janvetesnik/spark-lakehouse-starter/actions/workflows/ci.yml)

A local **Apache Spark 3.5.5 + Delta Lake 3.3.0** lakehouse for the 4IT346 course project. It covers:
- the Medallion layers (`Bronze → Silver → Gold`);
- a hard/soft **Data Quality** framework with quarantine tables and a persisted `dq_audit_results`;
- **Airflow 2.10.5** orchestration with DQ gates per layer;
- a **Streamlit + DuckDB** reporting layer that reads only Gold and DQ tables.

| Document | Content |
| :--- | :--- |
| [`docs/STUDENT_ASSIGNMENT.md`](./docs/STUDENT_ASSIGNMENT.md) | Assignment specification and grading rubric |
| [`docs/SANITY_CHECKS.md`](./docs/SANITY_CHECKS.md) | Expected 14-day / 200-day numbers and KPI glossary |
| [`docs/architecture.md`](./docs/architecture.md) | Architecture, SCD2 design, DQ design, orchestration, evidence table with screenshots |
| [`docs/runbook.md`](./docs/runbook.md) | Setup, every job command, backfills, holdout procedure, idempotency check, troubleshooting |
| [`docs/skew_evidence.md`](./docs/skew_evidence.md) | Skew analysis of the `crm_events` client join (baseline vs. broadcast) |
| [`docs/nlp_comment_sentiment.md`](./docs/nlp_comment_sentiment.md) | NLP bonus: sentiment and topics of survey comments |
| [`docs/handover/TerabyteMe_handover_deck.pdf`](./docs/handover/TerabyteMe_handover_deck.pdf) | Final async handover deck, 15 slides (the editable `.pptx` is next to it) |
| [`notebooks/Demand_Forecasting_Lab_Terabyte_Me.ipynb`](./notebooks/Demand_Forecasting_Lab_Terabyte_Me.ipynb) | Day 3 lab: executed demand-forecasting notebook (Spark 4.3.0, [Colab](https://colab.research.google.com/drive/1Msz9i63IUnIzHDLB2JzgK4l_0_npKJUq)) |

---

## Team and ownership

| Role | Member | Scope |
| :--- | :--- | :--- |
| A – HR | Vilém Havrda | `silver_employees_scd2` (SCD Type 2), `silver_timesheets`, Gold HR/eNPS and churn features, View 2 HR |
| B – Finance | Farid Hajizada | `silver_projects` / `silver_invoices` / `silver_expenses` (FX to EUR), `gold_project_profitability` + `gold_project_summary`, View 1 Finance |
| C – CRM, surveys, FX | Jiří Husák | `silver_fx_rates_daily` (forward-fill), `silver_crm_events` (skew-aware join), survey responses/answers, Gold client engagement, View 3 CRM |
| D – Integration | Jan Vetešník | Bronze (all 10 datasets), DQ framework and gates, Airflow DAG, CI, range backfills, idempotency check, `gold_department_finance`, NLP bonus mart, View 4 DQ Health, docs |

## Status (17 Dec 2026)
- All 10 feeds, every Silver table and the 5 required Gold marts (+ `gold_project_summary` and the
  NLP bonus mart) are built on the 200 dev days (2026-01-01 – 2026-07-19); all 4 views are live.
- Final Airflow run for 2026-07-19: **23/23 tasks green** in 2 h 44 min; all three DQ gates 0 FAIL
  (Gold 54 PASS); reporting check 25 PASS / 0 FAIL.
- Full re-run proof: `scripts/check_idempotency.py` → **36/36 Delta tables identical**, audit
  statuses identical.
- CI: 5 checks green on `main`; 142 tests pass (pytest).
- Day 3 lab (Colab, Spark 4.3.0): the tuned GBT forecasts December 2016 for all 1,849 products with
  MAE 7,714 / RMSE 26,177 (naive forecast 9,564 / 30,253); bonus: Chronos-2 zero-shot forecast.
- 70-day holdout: not run yet, because the holdout files are not available to the team; the
  procedure is ready in [`docs/runbook.md`](./docs/runbook.md) §4.1.
- Evidence with screenshots: [`docs/architecture.md`](./docs/architecture.md) §7.2–7.3; holdout
  procedure: [`docs/runbook.md`](./docs/runbook.md) §4.1.

---

## Architecture in one picture

```text
data/landing (R2 download, SHA-256 verified)
  └─▶ Bronze   10 Delta tables, raw + metadata (_batch_date, _ingested_at, _source_file), partitioned by _batch_date
        └─▶ dq_bronze_gate
              └─▶ Silver   typed, deduplicated, SCD2 / FX forward-fill / EUR conversion
                    │      rejected rows → silver_quarantine/<table> with dq_reasons (no silent loss)
                    └─▶ dq_silver_gate
                          └─▶ Gold   business marts rebuilt as of batch_date
                                └─▶ dq_gold_gate
                                      └─▶ refresh_reporting_layer   (tables + columns the views read)
                                            └─▶ Streamlit views (DuckDB delta_scan on Gold + dq_audit_results)
```

Every Spark job writes its checks to `lakehouse/dq/dq_audit_results`. A gate fails when a hard
rule fails, or when a required table has no audit rows for the day ("no silent skips").

---

## Quickstart

### 1. Prerequisites
- **Docker Desktop** with Docker Compose v2, and Git.
- *(Optional)* [`uv`](https://docs.astral.sh/uv/) for local lint and the reporting tests.

> **Windows:** run Spark and `pytest` inside the containers. No local Java or `winutils.exe` is
> needed.

### 2. Configure and start the stack
```bash
cp .env.example .env          # PowerShell: copy .env.example .env
docker compose up -d --build
```
In `.env`, fill in the `R2_*` values from the instructor, and keep `R2_PREFIX=course-2026/archives`
and `AIRFLOW_UID=185`. **Never commit `.env`**; Gitleaks scans every push.

### 3. Download and verify the dataset (200 days, `2026-01-01` – `2026-07-19`)
```powershell
.\scripts\download_data.ps1          # macOS / Linux: ./scripts/download_data.sh
```
The script downloads the archive listed in `MANIFEST.sha256`, verifies its SHA-256 and extracts it
into `./data/landing`. Expected: 10 dataset folders, `fx_rates` with 142 partitions (weekdays
only) and `employee_surveys` with 16 (pulse waves only).

### 4. Run one day end to end (Airflow)
Open http://localhost:8080 (`admin` / `admin`), **unpause** `medallion_daily_pipeline`, then:
```bash
docker compose exec airflow-scheduler airflow dags trigger medallion_daily_pipeline -e 2026-01-02T00:00:00
```
- One DAG run = one logical day.
- Measured on a 2-core laptop: about 1 h 44 min for the full DAG of 2026-07-19.
- Pause the DAG when you are done. The scheduled run for "today" correctly fails at
  `sense_landing_files`, because the dataset has no files for that day.

### 5. Load all 200 days (range backfill: hours instead of ~340 h of daily DAG runs)
Every command runs as
`docker compose exec spark-master spark-submit --master spark://spark-master:7077 --driver-memory 2g --conf spark.log.level=WARN /opt/workspace/<script> <arguments>`.
Run them in this order (`S` = `2026-01-01`, `E` = `2026-07-19`):

| # | Script | Arguments |
| :---: | :--- | :--- |
| 1 | `spark_jobs/bronze/ingest_clients.py`, `ingest_reference.py` | `--batch-date E` |
| 2 | `spark_jobs/bronze/ingest_hr.py`, `ingest_finance.py`, `ingest_crm_surveys.py` | `--batch-date S --end-date E` |
| 3 | `spark_jobs/silver/transform_clients.py`, `transform_fx_rates.py` | `--batch-date E` |
| 4 | `spark_jobs/silver/transform_employees_scd2.py` | `--batch-date S --end-date E` |
| 5 | `spark_jobs/silver/transform_invoices_expenses.py` | `--batch-date S --end-date E` |
| 6 | `scripts/backfill_silver_days.py` (timesheets, CRM events, surveys) | `--start S --end E` |
| 7 | every `spark_jobs/gold/build_*.py` that is wired into the DAG | `--batch-date E` |
| 8 | `dq/gate.py` | `--layer gold --batch-date E --tables <Gold tables>` |
| 9 | `dq/reporting_check.py` | `--batch-date E --tables <Gold tables>` |
| 10 | `scripts/check_coverage.py` | `--start S --end E` |

Measured on the 2-core laptop:
- Bronze: about 1.5 h;
- Silver finance: about 70 min;
- timesheets + CRM events + surveys: 167 min.

The range CLIs process 31-day chunks: one Delta write per table and chunk, with the DQ checks still
evaluated per day. Tests prove they give exactly the same tables, quarantine and audit as the
day-by-day run. The same procedure loads the **70-day holdout** (`2026-07-20` – `2026-09-27`), see
[`docs/runbook.md`](./docs/runbook.md) §4.1.

### 6. Verify
```bash
# sanity numbers vs. docs/SANITY_CHECKS.md -> "RESULT: ALL OK"
.../scripts/check_bronze_counts.py --start 2026-01-01 --end 2026-07-19
.../scripts/check_silver_hr_counts.py --start 2026-01-01 --end 2026-07-19
.../scripts/check_silver_finance_counts.py --start 2026-01-01 --end 2026-07-19
# idempotency: snapshot, re-run the same day(s), snapshot, compare -> "RESULT: ALL OK"
.../scripts/check_idempotency.py snapshot --label before
.../scripts/check_idempotency.py snapshot --label after
.../scripts/check_idempotency.py compare --before before --after after
```
(`...` = the `spark-submit` prefix from step 5.)

### 7. Open the dashboard
http://localhost:8501. The tabs are Overview, 1. Finance & Profitability, 2. HR, Attrition & eNPS
(with the NLP comment insights), 3. CRM Engagement and 4. Pipeline & DQ Health.

### 8. Tests and lint
```bash
docker compose run --rm spark-master pytest -v     # PySpark, DQ and downloader tests
uv run pytest tests/test_reporting_*.py -v         # reporting metrics (pure pandas)
uv run ruff check .
uv run ruff format --check .
```

---

## Repository layout

```text
├── dags/medallion_daily_dag.py   # Airflow DAG: sensor → Bronze → gate → Silver → gate → Gold → gate → reporting check
├── spark_jobs/
│   ├── common/spark_session.py   # Delta SparkSession builder and path helpers
│   ├── bronze/                   # ingest_clients / reference / hr / finance / crm_surveys (single day or --end-date range)
│   ├── silver/                   # clients, employees_scd2, timesheets, fx_rates, invoices_expenses, crm_events, surveys
│   └── gold/                     # build_* marts (rebuilt as of --batch-date)
├── dq/
│   ├── framework.py              # DQCheckResult, dq_audit_results writer, enforce_dq_gate
│   ├── checks.py                 # reusable hard/soft rules (schema, keys, SCD2, reconciliation, ratios, FK, ranges)
│   ├── gate.py                   # layer gate used by dq_bronze/silver/gold_gate
│   └── reporting_check.py        # refresh_reporting_layer: tables and columns the views read
├── reporting/                    # Streamlit app, views/, *_metrics.py (pure pandas), db.py (DuckDB delta_scan)
├── scripts/                      # R2 downloader, sanity/coverage/idempotency checks, range backfill, skew benchmark
├── tests/                        # PySpark + DQ + reporting unit tests (one shared SparkSession)
└── docs/                         # architecture, runbook, sanity checks, skew + NLP evidence, img/
```

---

## CI

GitHub Actions ([`.github/workflows/ci.yml`](./.github/workflows/ci.yml)) runs on every push and
pull request:

| Job | Checks |
| :--- | :--- |
| `lint-and-uv` | `uv lock --check`, `ruff check`, `ruff format --check`, shell syntax, `docker compose config` |
| `unit-tests` | `uv run pytest -v` (Python 3.11 + Java 17, the whole suite in one SparkSession) |
| `gitleaks` | secret scan of the full Git history |
| `semgrep` | OSS SAST |
| `trivy` | vulnerability, secret and IaC scans |

---

## Local service URLs

| Service | URL | Credentials |
| :--- | :--- | :--- |
| Apache Airflow | http://localhost:8080 | `admin` / `admin` |
| Spark Master UI | http://localhost:8081 | – |
| Spark Worker UI | http://localhost:8082 | – |
| Spark History Server | http://localhost:18080 | – |
| Streamlit reporting | http://localhost:8501 | – |
| MinIO console *(optional, `--profile minio`)* | http://localhost:9001 | `minioadmin` / `minioadmin` |
