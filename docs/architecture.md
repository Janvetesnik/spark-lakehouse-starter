# Lakehouse Architecture Design Document

> Team **Terabyte Me** (FIS VŠE 4IT346, WS 2026/27). Target: **110 / 110**.
> Requirements: [`STUDENT_ASSIGNMENT.md`](./STUDENT_ASSIGNMENT.md); expected numbers:
> [`SANITY_CHECKS.md`](./SANITY_CHECKS.md) **v0.3.1**. How to run, backfill and troubleshoot:
> [`runbook.md`](./runbook.md). Section owners write their parts; Role D (integrator) merges.

---

## 1. System & Medallion Architecture Diagram

```mermaid
flowchart LR
    subgraph Landing["Landing Zone ./data/landing (R2 download, SHA-256 verified)"]
        L1["clients · projects · survey_questions (full loads)"]
        L2["employees · timesheets · invoices · expenses · crm_events (daily)"]
        L3["fx_rates (weekdays only) · employee_surveys (pulse waves only)"]
    end

    Sensor{{"sense_landing_files<br/>weekday-aware"}}
    Landing --> Sensor

    subgraph Bronze["Bronze (Delta, raw, zero-lossy)"]
        B["10 tables<br/>+ _batch_date · _ingested_at · _source_file<br/>+ _raw_record (JSONL)"]
    end
    Sensor --> Bronze
    Bronze --> GB{"dq_bronze_gate"}

    subgraph Silver["Silver (Delta, typed, conformed)"]
        S1["silver_clients · silver_projects<br/>silver_employees_scd2 · silver_fx_rates_daily"]
        S2["silver_timesheets · silver_invoices · silver_expenses<br/>silver_crm_events · silver_survey_responses · silver_survey_answers"]
        S1 --> S2
    end
    GB --> Silver
    Silver --> Q[("silver_quarantine/*<br/>dq_reasons + _batch_date")]
    Silver --> GS{"dq_silver_gate"}

    subgraph Gold["Gold (Delta, marts)"]
        G["gold_project_profitability · gold_department_finance<br/>gold_client_engagement · gold_hr_enps_analytics<br/>gold_employee_churn_features (+ bonus marts)"]
    end
    GS --> Gold
    Gold --> GG{"dq_gold_gate"}
    GG --> R["Streamlit + DuckDB delta_scan<br/>4 views"]

    A[("dq/dq_audit_results")]
    Bronze -. checks .-> A
    Silver -. checks .-> A
    Gold -. checks .-> A
    A -. reads .-> GB
    A -. reads .-> GS
    A -. reads .-> GG
    A -. view 4 .-> R
    Q -. view 4 .-> R
```

Everything runs locally in Docker: Spark 3.5.5 + Delta Lake 3.3.0 (master, 1 worker with
2 cores, history server), Airflow 2.10.5 (LocalExecutor, Postgres metadata) and the
Streamlit/DuckDB reporting container. Every job is a `spark-submit` of one Python file in
`spark_jobs/<layer>/`, parameterised by `--batch-date` (Airflow `{{ ds }}`) and `--run-id`.

---

## 2. Storage Format & Partitioning Strategy

| Layer | Path Pattern | Partition Column(s) | Write / Idempotency Strategy |
| :--- | :--- | :--- | :--- |
| **Bronze (Full Load)** | `lakehouse/bronze/<table>` (`clients`, `projects`, `survey_questions`) | None | Overwrite + `overwriteSchema` (older snapshots stay in Delta time travel) |
| **Bronze (Daily Batch)** | `lakehouse/bronze/<table>` | `_batch_date` | Delta `mode("overwrite")` + `replaceWhere "_batch_date = DATE 'D'"`: only day D is atomically replaced; first write creates the partitioned table |
| **Silver (daily facts, e.g. `silver_timesheets`)** | `lakehouse/silver/<table>` | `_batch_date` | `replaceWhere _batch_date = D` (only the processed day is replaced) |
| **Silver (`silver_employees_scd2`)** | `lakehouse/silver/silver_employees_scd2` | None (~1.4k rows) | Full overwrite, rebuilt from all Bronze snapshots `<= D` (as-of rebuild) |
| **Silver (`silver_fx_rates_daily`)** | `lakehouse/silver/silver_fx_rates_daily` | None (6 rows/day) | Full overwrite, recomputed from all Bronze rates `<= D` (calendar spine + LOCF) |
| **Silver dimensions (`silver_clients`, `silver_projects`)** | `lakehouse/silver/<table>` | None | Full overwrite from the full-load Bronze table |
| **Silver Quarantine** | `lakehouse/silver_quarantine/<table>` | `_batch_date` | Delete `_batch_date` + append |
| **Gold** | `lakehouse/gold/<table>` | None (small marts) | Rebuilt from Silver and overwritten on every run (deterministic, idempotent, also correct for backfills) |
| **DQ Audit** | `lakehouse/dq/dq_audit_results` | `batch_date` | Delete `(batch_date, layer, table_name)` + append |

### 2.1 Bronze contract (zero lossy transformations)
Implemented once in `spark_jobs/bronze/common.py` and used by all 5 Bronze jobs.
- **CSV and JSON business columns are read as strings, matched by header/field name.** Dates
  (`issued_at = "15.01.2026"`), amounts (`"85.50"`) and empty values stay exactly as delivered.
  Typing happens in Silver, where a value that does not parse goes to quarantine with a
  reason, never to a silent NULL. Parquet (`timesheets`) keeps its native types.
- **Nested JSON stays raw:** `crm_events.payload` and `employee_surveys.answers` are kept as raw
  JSON text. JSONL tables also keep the full original line in `_raw_record`, because Spark's
  JSON parser normalises numbers inside nested objects (`123.450` → `123.45`).
- **Metadata on every row:** `_batch_date` (date), `_ingested_at` (timestamp), `_source_file`.
- **Bronze never deduplicates, filters or quarantines.** Planted duplicates and anomalies are
  only measured (soft checks) and handled in Silver.
- **Missing deliveries:** `fx_rates` has no files on Saturdays/Sundays and `employee_surveys`
  only on pulse-wave days (16 of 200 days, 0 in the holdout). These are logged as PASS with
  0 rows. A missing mandatory weekday partition fails the job and the Bronze gate.
- **Verified (3 Dec 2026):** `scripts/check_bronze_counts.py` = `RESULT: ALL OK` (25 metrics =
  SANITY v0.3.1 §1.A/B) on the first run and again after a full re-run of the same days.
- **Backfill mode (`--end-date`):** days are processed in 31-day chunks with ONE Delta write per
  table and chunk (`replaceWhere _batch_date IN (...)` over the days that have files) and one
  audit write per chunk; checks still run per day. Day-by-day Delta commits on the Windows bind
  mount made a 200-day backfill take > 1 day (each commit lists the growing `_delta_log`);
  chunked it takes ≈ 1.5 h. A unit test proves both modes produce identical rows and audit.
- **Verified for all 200 days (4 Dec 2026):** `RESULT: ALL OK`, Bronze audit 4,522 PASS /
  400 WARN / 0 FAIL.

---

## 3. SCD Type 2 Design (`silver_employees_scd2`)

Job: `spark_jobs/silver/transform_employees_scd2.py` (pure logic in `type_snapshots`,
`dedup_snapshots`, `build_scd2`; unit-tested in `tests/test_silver_hr.py`).

- **Source:** the daily full snapshots in `bronze/employees` (all raw strings). Every run for
  `batch_date` D rebuilds the dimension from all valid snapshots with `_batch_date <= D` and
  overwrites the table. Past Bronze partitions never change, so the result depends only on D:
  re-runs and backfills are idempotent by construction and no incremental MERGE state can drift.
  The cost is small (240k snapshot rows after 200 days, 324k after the holdout).
- **Tracked attributes:** `department`, `role`, `hourly_rate_eur`, `is_active`,
  `termination_date`, `churn_type`. Values are typed first (`"90.00"` and `"90.0"` are the
  same rate), then hashed null-safely (`sha2` over the 6 values, NULL -> `<null>`).
- **Change detection (gaps and islands):** per `emp_id` ordered by `snapshot_date`, a row
  starts a new version when its hash differs from the previous snapshot. Consecutive unchanged
  snapshots collapse into one version; A -> B -> A produces three versions. Changes in
  non-tracked attributes (`work_mode`, `seniority_level`, ...) do not open a version; those
  columns hold the value of the version's first snapshot.
- **Interval convention:** closed `[valid_from, valid_to]`. `valid_to` = the day before the
  next version's `valid_from`.
- **Open-end sentinel:** `valid_to = 9999-12-31` with `is_current = true` (no NULL handling
  in joins). Terminated employees keep a current version with `is_active = false`.
- **First version:** `valid_from = least(hire_date, first snapshot_date)`. The first observed
  state is assumed valid since hire, so a timesheet dated before the first snapshot still
  gets a rate in the point-in-time join.
- **Extra columns:** `version_number`, `first_snapshot_date`, `last_snapshot_date`,
  `record_hash`, `_batch_date` (as-of date), `_silver_updated_at`.
- **Quarantine:** `silver_quarantine/employees` (partition `_batch_date`) holds snapshot rows
  of D with a missing `emp_id` or a value that is present but does not parse (`snapshot_date`,
  `hourly_rate_eur` incl. `<= 0`, `is_active`, `hire_date`, `last_promotion_date`,
  `termination_date`, `distance_km`); the raw strings are kept in the `_raw` struct.
  Quarantined rows never enter the history.
- **Duplicate snapshots:** one row per `(emp_id, snapshot_date)`; the earliest `_batch_date`
  wins, then the lowest `record_hash`, then `_source_file`.
- **Expected result (SANITY_CHECKS 1.C, 200 days):** 1,200 employees, 1,399 versions,
  113 terminated, earliest termination 2026-02-24 (`scripts/check_silver_hr_counts.py`).

- **Point-in-Time Join Condition:**
  ```sql
  SELECT ts.*, emp.hourly_rate_eur, ts.hours * emp.hourly_rate_eur AS labor_cost_eur
  FROM silver_timesheets ts
  JOIN silver_employees_scd2 emp
    ON  ts.emp_id = emp.emp_id
    AND ts.work_date BETWEEN emp.valid_from AND emp.valid_to   -- closed interval
  ```

---

---

## 4. Near-Duplicate Tie-Breaker Policy

| Dataset | Business Key | Tie-Breaker Ordering Rule | Rationale |
| :--- | :--- | :--- | :--- |
| `timesheets` | `ts_id` | 1) row passing all quarantine rules first, 2) `hours` asc, 3) `project_id`, `work_date`, `emp_id` asc (NULLs last), 4) `_source_file`. A `ts_id` already delivered in an earlier Bronze batch is a late duplicate (first delivery wins). | A valid version of a near-duplicate beats an invalid one (`hours = 25` vs `6`), then the "lowest valid positive value" rule from SANITY_CHECKS. All keys are row content, so the winner never depends on file order; remaining ties are identical rows. Preferring valid versions should put days 1-14 at the upper end of the official 26,709-26,711 range (checked by `scripts/check_silver_hr_counts.py`). |
| `expenses` | `exp_id` | 1) row passing all quarantine rules first, 2) higher `amount` ("highest value" option of SANITY_CHECKS §5), 3) `currency`, `expense_date`, `category`, `department` asc (NULLs last), 4) `_source_file`. An `exp_id` already delivered in an earlier Bronze batch is a late duplicate (first delivery wins). Rows with a NULL `exp_id` are not merged; each is quarantined. | A valid version beats an invalid one; among near duplicates the higher amount is the conservative cost figure. All keys are row content, so the winner never depends on file order (`test_expenses_dedup_is_deterministic`). Expected 7,191 → 6,552 distinct (639 duplicates) on days 1-14, checked by `scripts/check_silver_finance_counts.py`. |
| `invoices` | `inv_id` | 1) valid row first, 2) newest ingestion, 3) `_raw_record` (exact JSONL line), 4) `_source_file`; late duplicates across batches: first delivery wins | Same rules as above; SANITY_CHECKS reports no invoice duplicates, so this is a safety net (logged by `duplicate_rate_inv_id`). |
| `employee_surveys` | `survey_id` | 1) latest `submitted_at`, 2) newest ingestion, 3) lexicographically first `_source_file` | Deterministic on row content and lineage only. Measured on days 1-14: duplicates never cross `_batch_date`, so deduplicating inside the batch is enough (787 raw → 746 distinct, 41 duplicates = SANITY v0.3.1). |
| `fx_rates` | `(rate_date, currency_from, currency_to)` | latest ingestion wins | Rates are recomputed from Bronze on every run, so the latest delivery of a rate is the valid one. |

---

## 5. Spark Shuffle Skew Analysis (`crm_events` — `VIP_CORP_001`)

`VIP_CORP_001` owns **19,151 of 42,507** CRM events on days 1-14 (**45.05 %**). A shuffle
(sort-merge) join on `client_id` sends all of them to one task. Full analysis, method and
reproduction commands: [`skew_evidence.md`](./skew_evidence.md) (Role C).

**Strategy:** `silver_crm_events` **broadcasts** the 300-row `silver_clients` dimension
(`F.broadcast(clients)`), so the large events side is never shuffled for the join. This is the
default of `transform_crm_events.py` (`--skew-strategy broadcast`).
`--skew-strategy baseline` forces the skewed sort-merge join (AQE and auto-broadcast off) for
the comparison.

### Before vs. After Skew Mitigation Metrics
(days 1-14 replicated 50x = 2,125,350 events, 2-core worker, 8 shuffle partitions; `scripts/skew_benchmark.py` + `scripts/skew_metrics.py`)

| Metric | Unoptimized (Skewed Shuffle Join) | Optimized (Broadcast Join) |
| :--- | :---: | :---: |
| **Strategy / Config** | Sort-Merge Join (`hint("merge")`, AQE off, `autoBroadcastJoinThreshold=-1`) | `F.broadcast(silver_clients)` |
| **Wall time (2 runs)** | 39.2 s / 42.9 s | 35.6 s / 41.6 s |
| **Max vs. median task** | shuffle read max 875 KB vs median 122 KB (**7.2x**); task time 4.1–4.7x the median | no join shuffle (no task can be overloaded) |
| **Total shuffle read** | 3,558 KB | 30 KB (**~118x less**) |
| **Spill (Memory / Disk)** | none at this size | none |

At this data size wall time is within run-to-run noise. The evidence is the cause of skew
(one overloaded task, shuffle volume), which the broadcast removes completely.

### Spark UI Screenshots
History Server: `http://localhost:18080` → application → stage of the join → "Summary Metrics".
- **Baseline (Skewed):** `docs/img/skew_baseline_stage18_summary.png`: stage 18 of the shuffle
  join, 8 reduce tasks, median 121.6 KiB, **max 875.4 KiB (~7x)**, the `VIP_CORP_001` partition.
- **Optimized:** `docs/img/skew_broadcast_stages.png`: no stage shuffles the events; the visible
  Shuffle Read / Write values are bytes to a few KiB.
- Details and reproduction: [`skew_evidence.md`](./skew_evidence.md).

![Baseline stage 18: Summary Metrics](img/skew_baseline_stage18_summary.png)
![Broadcast run: stage list with Shuffle Read / Write](img/skew_broadcast_stages.png)

---

## 6. Data Quality & Quarantine Architecture

### 6.1 Three levels of protection
1. **Row level (Silver):** invalid rows go to `silver_quarantine/<table>` with **all** failure reasons in `dq_reasons: array<string>` and `_batch_date`. Nothing is dropped silently.
2. **Table level (every job):** checks from `dq/checks.py` (+ `check_not_null` from `dq/framework.py`) are written to `dq/dq_audit_results` in **one** `write_audit_results` call per table and batch. `enforce_dq_gate` then fails the job on any `ERROR`.
3. **Layer gates (Airflow):** `dq/gate.py --layer bronze|silver|gold` reads the audit for `(batch_date, layer)`. It fails if any `ERROR` check failed **or** if a required table has no audit rows (`audit_present`, so a check that silently did not run cannot pass). The gate blocks all downstream tasks.

Status semantics: no violation → `PASS`; violation of a `WARN` check → `WARN` (logged, pipeline
continues); violation of an `ERROR` check → `FAIL`. Ratio checks store the raw counts
(`failed_count`, `total_count`), so View 4 can chart rates.

**Zero silent data loss** is proven per table and batch by `reconciliation_no_silent_loss`
(`ERROR`): source rows = valid + quarantined + deduplicated.

### 6.2 Check matrix

| Layer | Table | Check Name | Severity | Rule / Threshold | Action on Failure |
| :--- | :--- | :--- | :---: | :--- | :--- |
| Bronze | all 10 tables | `non_empty_partition` | `ERROR` | day's partition has rows (`fx_rates` on Sat/Sun and `employee_surveys` on non-wave days may be empty → PASS) | Fail job + Bronze gate |
| Bronze | all 10 tables | `required_columns` | `ERROR` | all required business columns + `_batch_date`, `_ingested_at`, `_source_file` exist | Fail job |
| Bronze | all 10 tables | `not_null_<key>` | `WARN` | key not NULL (catches malformed JSONL lines, kept in `_raw_record`) | Log, continue |
| Bronze | all 10 tables | `duplicate_rate_<key>` | `WARN` | surplus duplicate rows ≤ 5 % (fires on planted duplicates: timesheets, expenses, surveys) | Log, continue (Silver deduplicates) |
| Silver | `silver_clients` | `not_null_client_id` | `ERROR` | `client_id IS NOT NULL` (Reference sample) | Fail task |
| Silver | `silver_employees_scd2` | `non_empty_partition` | `ERROR` | today's Bronze snapshot has rows | Fail task |
| Silver | `silver_employees_scd2` | `expected_schema`, `not_null_emp_id`, `not_null_valid_from` | `ERROR` | typed schema, non-null keys | Fail task |
| Silver | `silver_employees_scd2` | `unique_emp_id_valid_from`, `scd2_no_overlaps`, `scd2_single_current` | `ERROR` | unique `(emp_id, valid_from)`, closed intervals never overlap, exactly 1 current version | Fail task |
| Silver | `silver_employees_scd2` | `reconciliation_no_silent_loss` | `ERROR` | today's snapshot rows = kept + quarantined + deduplicated | Fail task |
| Silver | `silver_employees_scd2` | `quarantine_ratio_le_8pct` | `WARN` | quarantined snapshot rows <= 8 % | Log, continue |
| Silver | `silver_employees_scd2` | `accepted_values_department/seniority_level/work_mode/churn_type` | `WARN` | domain values from the assignment (current versions) | Log, continue |
| Silver | `silver_employees_scd2` | `snapshot_date_matches_batch_date`, `inactive_without_termination_date`, `employee_missing_from_snapshot` | `WARN` | delivery consistency, current employee absent from today's snapshot | Log, continue |
| Silver | `silver_timesheets` | `non_empty_partition` | `ERROR` | Bronze partition of D has rows | Fail task |
| Silver | `silver_timesheets` | `expected_schema`, `not_null_ts_id/emp_id/work_date`, `unique_ts_id` | `ERROR` | typed schema, keys, one row per `ts_id` | Fail task |
| Silver | `silver_timesheets` | `valid_rows_pass_quarantine_rules` | `ERROR` | no valid row has `hours <= 0`, `hours > 24` or NULL `project_id` | Fail task |
| Silver | `silver_timesheets` | `reconciliation_no_silent_loss` | `ERROR` | Bronze rows = valid + quarantined + deduplicated (in-batch + late) | Fail task |
| Silver | `silver_timesheets` | `quarantine_ratio_le_8pct` | `WARN` | > 8 % quarantined (fires on real data: ~19 %) | Log, continue |
| Silver | `silver_timesheets` | `duplicate_rate_ts_id`, `zombie_timesheets` | `WARN` | duplicate rate > 5 %, any `work_date >= termination_date` | Log, continue |
| Silver | `silver_timesheets` | `fk_emp_id_exists`, `fk_project_id_exists` | `WARN` | valid rows reference a known employee / project | Log, continue |
| Silver | `silver_fx_rates_daily` | `not_null_rate` | `ERROR` | no NULL rate after forward-fill | Fail task |
| Silver | `silver_fx_rates_daily` | spine completeness | `ERROR` | one row per calendar day × currency pair (days 1-14: 14 × 6 = 84 rows) | Fail task |
| Silver | `silver_crm_events` | `not_null_event_id`, `not_null_event_ts`, `unique_event_id` | `ERROR` | keys present, one row per event | Fail task |
| Silver | `silver_crm_events` | `accepted_values_event_type`, `range_api_latency_ms` | `ERROR` | 5 known event types, latency ≥ 0 | Fail task |
| Silver | `silver_crm_events` | `reconciliation_no_silent_loss` | `ERROR` | source = valid + quarantined + deduplicated | Fail task |
| Silver | `silver_crm_events` | `quarantine_ratio_le_8pct` | `WARN` | > 8 % quarantined | Log, continue |
| Silver | `silver_survey_responses` | `not_null_survey_id`, `unique_survey_id`, `range_enps_score` (0–10), `accepted_values_enps_category` | `ERROR` | keys, eNPS domain | Fail task |
| Silver | `silver_survey_responses` | `reconciliation_no_silent_loss` / `quarantine_ratio_le_8pct` | `ERROR` / `WARN` | source = valid + quarantined + deduplicated / ratio | Fail / log |
| Silver | `silver_survey_answers` | `unique_survey_id_question_id`, `score_within_scale` | `ERROR` | one answer per question, score within `[scale_min, scale_max]` of the question | Fail task |
| Silver | `silver_survey_answers` | `reconciliation_no_silent_loss` / `quarantine_ratio_le_8pct` | `ERROR` / `WARN` | exploded answers = valid + quarantined / ratio | Fail / log |
| Silver | `silver_survey_answers` | `missing_written_comment` | `WARN` | blank/NULL `written_answer` (days 1-14: 61 in Silver + 1 in quarantine = 62 = SANITY) | Log, continue |
| Silver | `silver_projects` | `not_null_project_id`, `unique_project_id`, `reconciliation_no_silent_loss` | `ERROR` | keys; source = valid + quarantined (`missing_project_id`, `invalid_budget_eur`) | Fail task |
| Silver | `silver_projects` | `accepted_values_status` | `WARN` | status ∈ Planned / Active / Completed / OnHold | Log, continue |
| Silver | `silver_invoices`, `silver_expenses` | `non_empty_partition`, `not_null_<key>`, `unique_<key>`, `zero_null_amount_eur`, `reconciliation_no_silent_loss` | `ERROR` | mandatory daily partition, keys, every valid row converted to EUR, source = valid + quarantined + deduplicated | Fail task |
| Silver | `silver_invoices` | `fk_project_id_exists` (orphans / source, max 2 %), `quarantine_ratio_le_8pct`, `duplicate_rate_inv_id` | `WARN` | orphan rate (days 1-14: 43 / 4,445 ≈ 0.97 %) | Log, continue |
| Silver | `silver_expenses` | `quarantine_ratio_le_8pct`, `duplicate_rate_exp_id`, `accepted_values_category` | `WARN` | planted duplicates (~8.9 % on days 1-14) fire `duplicate_rate` on purpose | Log, continue |
| Gold | `gold_project_profitability` | `not_null_project_id`, `not_null_year_month`, `unique_project_id_year_month`, `reconciliation_no_silent_loss_invoices`, `reconciliation_no_silent_loss_timesheets` | `ERROR` | grain unique; every Silver invoice and timesheet `<= batch_date` lands in exactly one mart row | Fail task + Gold gate |
| Gold | `gold_project_profitability` | `timesheets_without_point_in_time_rate`, `not_null_client_id` | `WARN` | timesheet hours with no SCD2 version on `work_date` (counted, but no labour cost); project without a client | Log, continue |
| Gold | `gold_project_summary` | `not_null_project_id`, `unique_project_id`, `reconciliation_no_silent_loss_projects`, `reconciliation_no_silent_loss_timesheets` | `ERROR` | one row per project of `silver_projects`; totals match the monthly mart | Fail task + Gold gate |
| Gold | `gold_department_finance` | `not_null_year_month`, `unique_department_category_year_month`, `reconciliation_no_silent_loss` | `ERROR` | grain unique; Σ `expense_count` = Silver expenses `<= batch_date` (no expense lost in the aggregation) | Fail task + Gold gate |
| Gold | `gold_department_finance` | `not_null_department`, `not_null_category`, `department_without_headcount`, `range_billable_utilization_pct` (0–100) | `WARN` | expense department without active employees in the month; utilization outside 0–100 % (e.g. weekend work) | Log, continue |
| Gold | `gold_survey_comment_sentiment` (NLP bonus) | `not_null_survey_id`, unique comment key, `range_sentiment_score` (−1..1), `accepted_values_sentiment_label`, `reconciliation_no_silent_loss` | `ERROR` | see `docs/nlp_comment_sentiment.md` | Fail task + Gold gate |
| Gold | `gold_hr_enps_analytics` | `not_null_survey_wave`, `unique_department_seniority_level_work_mode_survey_wave`, `range_enps_score` (−100..100), `range_voluntary_attrition_rate` / `range_involuntary_attrition_rate` (0..100), `enps_categories_add_up`, `driver_avg_within_scale` (1..5), `reconciliation_no_silent_loss` | `ERROR` | grain unique; promoters + passives + detractors = respondents; every valid response of a started wave is a respondent or a repeated answer of the same employee | Fail task + Gold gate |
| Gold | `gold_hr_enps_analytics` | `repeated_response_per_employee_wave`, `respondent_without_employee_version`, `leaver_without_churn_type` | `WARN` | an employee answered twice in a wave (latest counts); no SCD2 version on the submission day (segment `Unknown`); a leaver without voluntary/involuntary type | Log, continue |
| Gold | `gold_employee_churn_features` | `not_null_emp_id`, `unique_emp_id`, `accepted_values_churned_within_quarter` ({0, 1}), `features_leak_free`, `label_after_cutoff`, `reconciliation_no_silent_loss`, `range_compa_ratio` (≥ 0), `range_wave1_enps_score` (0..10), `wave1_drivers_within_scale` (1..5) | `ERROR` | one row per employee active on Day 17; no feature built from data after the cut-off (`feature_max_source_date <= features_as_of`); a positive label has a termination after the cut-off | Fail task + Gold gate |
| Gold | `gold_employee_churn_features` | `not_null_compa_ratio`, `not_null_department` | `WARN` | employee without a peer median / department | Log, continue |
| Gold | `gold_client_engagement` | `not_null_client_id`, `not_null_event_date`, `unique_client_id_client_tier_event_type_event_date`, `reconciliation_no_silent_loss`, `range_avg_api_latency_ms` (≥ 0), `critical_tickets_within_event_count`, `latency_only_for_api_calls` | `ERROR` | grain unique; Σ `event_count` = Silver CRM events `<= batch_date` (601,497 on 200 days); critical tickets never exceed the events of the row; latency only on API calls | Fail task + Gold gate |
| Gold | `gold_client_engagement` | `not_null_client_tier` | `WARN` | event of a client without a tier | Log, continue |
| Gate | bronze / silver / gold | `audit_present` | `ERROR` | every required table of the layer has audit rows for the batch | Fail gate |

**Quarantine routing (`silver_quarantine/timesheets`, `dq_reasons`):** `missing_project_id`,
`non_positive_hours`, `hours_over_24`, `post_termination` (termination date from the current
`silver_employees_scd2` version as of D), plus `missing_ts_id`, `missing_emp_id`,
`missing_work_date`, `missing_hours`. One row can carry several reasons.

**Other quarantine tables:**
- `silver_quarantine/employees`: unparseable snapshot values (see §3).
- `silver_quarantine/crm_events`: `unknown_event_type`, `unparseable_timestamp`, `unknown_client_id`.
- `silver_quarantine/survey_responses`: `enps_out_of_range`.
- `silver_quarantine/survey_answers`: scores outside the question's scale (days 1-14: 38, of which 4 on Q01).

### 6.3 Threshold justification
- **8 % quarantine ratio** is the assignment's soft threshold (§4.3). On real data
  `silver_timesheets` quarantines ~19 % (6,342 of 33,051 distinct `ts_id` on days 1-14, planted
  anomalies), so the WARN fires while the pipeline continues. This is intended and shows that
  soft checks log without blocking.
- **5 % duplicate rate** in Bronze makes the planted duplicates visible as WARN (e.g.
  2026-01-14: timesheets 366 / 3,620 = 10.1 %, expenses 50 / 672 = 7.4 %).
- **Gate self-test rows.** The intentional negative test of the Silver gate on 26 Nov 2026 (gate
  run before the Silver audits existed, see runbook) wrote 8 `audit_present` FAIL rows, one per
  Silver table. Later runs that audited the same table and batch date replaced 6 of them (the
  audit replaces `(batch_date, layer, table_name)`); **2 remain**: `silver_employees_scd2` and
  `silver_fx_rates_daily`. They prove that a missing audit blocks the layer; they are not data
  errors. View 4 shows them as the only 2 FAIL rows under "DQ failures by rule & table"
  (`docs/img/view4_dq_failures.png`).
- **Early test batch dates.** View 4 counts 206 batch dates: the 200 dev days plus 6 batch dates
  from late November / early December 2026 (latest 2026-12-01), written by DAG test runs on days
  without landing files during the first Airflow tests (3–6 Dec). They hold audit rows only, no
  data: every Bronze and Silver row count equals the 200-day total (`check_idempotency.py`
  snapshot, 17 Dec).

### 6.4 Gold mart `gold_department_finance` (definitions)
- **Grain** `(department, category, year_month)`; the month comes from `expense_date` and is cut
  at the run's `batch_date` (`period_end = least(last day of month, batch_date)`).
- **Expenses:** `total_expense_eur` = Σ `amount_eur`, `expense_count` = number of valid,
  deduplicated `silver_expenses` rows.
- **Headcount (point-in-time):** distinct employees with an SCD2 version in the department that is
  active on at least one day of the month (`is_active`, `hire_date <= d < termination_date`). An
  employee who changes department in the month counts in both.
- **Billable hours:** valid `silver_timesheets` hours joined to the SCD2 version valid on
  `work_date` (`work_date BETWEEN valid_from AND valid_to`), so hours follow the department the
  employee belonged to on that day. Every valid timesheet has a `project_id`, so all valid hours
  are billable.
- **Utilization:** `available_hours = headcount × business days (Mon–Fri, holidays ignored) × 8`;
  `billable_utilization_pct = billable_hours / available_hours × 100` (NULL if no available
  hours). Headcount, hours and utilization are department-month values repeated on every
  category row; they must not be summed across categories.

### 6.5 Gold marts `gold_project_profitability` + `gold_project_summary` (definitions)
KPI formulas exactly as `docs/SANITY_CHECKS.md` §2.2–2.3.
- **Grain** `(project_id, year_month)`. Revenue goes to the month of `issued_date`, hours and cost
  to the month of `work_date`; both are cut at the run's `batch_date`.
- **Revenue:** `invoiced_revenue_eur` = Σ `amount_eur` of invoices, `credit_notes_eur` = Σ of
  credit notes (negative), `net_revenue_eur` = their sum (= Σ `net_amount_eur` of valid,
  non-orphan `silver_invoices`).
- **Labour cost (point-in-time):** `labor_cost_eur` = Σ `hours × hourly_rate_eur`, with the rate
  of the SCD2 version valid on `work_date` (`work_date BETWEEN valid_from AND valid_to`), so a
  raise only affects hours worked after it. `billable_hours` = Σ valid timesheet hours.
- **Margin:** `gross_margin_eur = net_revenue_eur − labor_cost_eur`;
  `gross_margin_pct = gross_margin_eur / net_revenue_eur × 100`, NULL when `net_revenue_eur = 0`.
- **Budget:** `budget_utilization_pct = labor_cost_eur / budget_eur × 100` (the month's labour in
  the monthly mart, total labour so far in the summary), NULL when the budget is 0 or missing.
- **`gold_project_summary`** (the "overall project summary view"): one row per project of
  `silver_projects` (zeros when a project has no activity yet) with the same metrics over all
  months, plus `first_month`, `last_month`, `active_months`.

### 6.6 HR marts `gold_hr_enps_analytics` + `gold_employee_churn_features` (definitions)
Shared helpers in `spark_jobs/gold/hr_common.py`. Both marts read `silver_employees_scd2`
**as known on a given day** (`scd2_as_of`): versions first observed after that day
(`first_snapshot_date`) are dropped and `valid_to` / `is_current` are derived again, exactly as
the SCD2 job would have built them on that day. A re-run of an old batch date after newer runs
(backfill) therefore never sees terminations or raises from its future.

**`gold_hr_enps_analytics`**, grain `(department, seniority_level, work_mode, survey_wave)`:
- **Segment (point-in-time):** attributes of the SCD2 version valid on `submitted_date` for
  respondents and on the wave's first day for the attrition cohort, never the current row.
  Respondents without a version on that day are shown as `Unknown` (WARN).
- **Respondent:** one valid `silver_survey_responses` row per `(emp_id, survey_wave)`; the latest
  submission counts if an employee answered twice (WARN + counted in the reconciliation).
- **eNPS** (`docs/SANITY_CHECKS.md` §2.1): `(promoters − detractors) / respondents × 100`;
  promoter Q01 9–10, passive 7–8, detractor 0–6; NULL without respondents. The three counts are
  stored, so the reporting layer recomputes eNPS for any filter instead of averaging scores.
- **Drivers:** `avg_qXX_<dimension>` = mean valid `numeric_score` of Q02–Q10 of the segment's
  respondents (quarantined out-of-range answers are not counted), `answers_qXX_<dimension>` =
  number of answers (weights for re-aggregation).
- **Attrition (headcount based, one quarter):** `headcount` = employees active on the wave's
  first day (`is_active`, `hire_date <= d < termination_date`); `voluntary_leavers` /
  `involuntary_leavers` = those of them whose `termination_date` lies in
  `[wave start, wave start + 3 months)` and is known on `batch_date`;
  `*_attrition_rate` = leavers / headcount × 100 (%). `attrition_window_end` (cut at
  `batch_date`) and `attrition_window_complete` show whether the quarter is fully observed.
- Only waves that started on or before `batch_date` appear: empty before 2026-01-09, waves 1
  and 2 unchanged through the holdout (0 survey partitions); the job never fails on 0 rows.

**`gold_employee_churn_features`**, grain `emp_id`, cut-off **Day 17 = 2026-01-17** (the day
after Wave 1, 2026-01-09..16):
- **Population:** employees active on the cut-off, attributes as known on the cut-off. Before
  the cut-off the table is empty (the snapshot does not exist yet).
- **Features (only data known on the cut-off):** `compa_ratio` = `hourly_rate_eur` / median
  rate of the `(department, seniority_level)` peers active on the cut-off (§2.4 of
  SANITY_CHECKS); `tenure_years`; `has_been_promoted`, `months_since_promotion` (since hire if
  never promoted); `work_mode`, `distance_km`, `manager_id`; early timesheets with
  `work_date <= cut-off` **and** `_batch_date <= cut-off` (hours summed per day:
  `early_days_worked`, `early_total_hours`, `early_avg_daily_hours`, `early_overtime_days`
  (> 8 h), `early_weekend_days`, `early_weekend_hours`); latest Wave 1 response:
  `wave1_responded`, `wave1_enps_score`, `wave1_qXX_<dimension>`.
- **Leakage proof:** `feature_max_source_date` = newest source date behind the features
  (version's first snapshot, timesheet work/delivery date, survey submission/delivery date);
  the hard check `features_leak_free` fails the job if it is after `features_as_of`.
- **Label (future by definition, never a feature):** `churned_within_quarter` = 1 if the
  termination known on `batch_date` lies in `(cut-off, cut-off + 3 months]` =
  2026-01-18..2026-04-17 (both churn types; `label_churn_type` tells which).
  `label_termination_date` keeps any later termination (for out-of-time labels such as churn in
  the 70-day holdout); `label_window_end` / `label_window_complete` show how much of the quarter
  has been observed. Features are identical for every `batch_date >= cut-off`; only the label
  columns grow (unit-tested).

---

## 7. Orchestration & Reporting Layer Design

### 7.1 Airflow DAG `medallion_daily_pipeline` (`dags/medallion_daily_dag.py`)
```
sense_landing_files
  → bronze_ingest  [ingest_clients, ingest_reference, ingest_hr, ingest_finance, ingest_crm_surveys]
  → dq_bronze_gate
  → silver_transform  [clients, employees_scd2 → timesheets, fx_rates → invoices_expenses,
                       clients → crm_events, surveys]
  → dq_silver_gate
  → gold_marts  [5 marts, parallel]
  → dq_gold_gate
  → refresh_reporting_layer  [dq/reporting_check.py]
```
- **Parameterised:** every task gets `--batch-date "{{ ds }}" --run-id "{{ run_id }}"`, so one
  DAG run = one logical day. Scheduled daily runs and backfills share the same code path.
- **`sense_landing_files`** checks the 3 full-load files and the day's partitions of the 5
  mandatory daily datasets. It expects `fx_rates` only Monday–Friday (`date +%u ≤ 5`) and never
  requires `employee_surveys`. If anything is missing it prints the list and fails, so nothing
  downstream runs on an incomplete delivery.
- **Retries & timeouts:** `retries=2`, `retry_delay=2 min`, `execution_timeout=30 min` and an
  `on_failure_callback` that logs DAG, task, logical date, run id and error. Gates have
  `retries=0`: a data-quality failure must not be retried blindly.
- **Concurrency:** `max_active_runs=1`, `max_active_tasks=2` (2-core worker). The Spark drivers run
  inside the Airflow container, so the scheduler's heartbeat tolerance is raised to 900 s
  (`AIRFLOW__SCHEDULER__SCHEDULER_ZOMBIE_TASK_THRESHOLD`). On 3 Dec 2026 the default 300 s
  killed two busy Bronze tasks; the retries recovered them automatically (see evidence).
- **Gates grow with the code:** `SILVER_GATE_TABLES` and `GOLD_GATE_TABLES` list the tables the
  gates require. `dq_gold_gate` is a real `dq/gate.py --layer gold` task (since PR #10) for
  `gold_project_profitability`, `gold_project_summary`, `gold_department_finance` and
  `gold_survey_comment_sentiment`; every new mart adds its
  `_gold_task("<job>")` and its table to `GOLD_GATE_TABLES`.
- **Range backfills are chunked, single days are not:** Bronze (`--end-date`, PR #9) and Silver
  finance (PR #13) process a date range in 31-day chunks with one Delta write per table and
  chunk and one audit write per chunk; every day is still evaluated and audited separately. On
  the Windows bind mount each Delta commit lists the growing `_delta_log`, so day-by-day ranges
  slowed down to minutes per day (Silver finance: ~12 min/day). Chunked: Silver finance 200 days
  in ~70 min instead of 40+ h. Late duplicates use the first Bronze delivery of every key, so a
  key counts as "already delivered" for day D exactly as in the day-by-day rule. Unit tests prove
  chunked == day by day (tables and audit). Airflow runs one day per DAG run and uses the
  unchanged single-day path.
- **`refresh_reporting_layer` is a check, not a cache refresh** (PR #22): the views read Gold and
  `dq_audit_results` live through DuckDB, so there is nothing to refresh. The last task runs
  `dq/reporting_check.py` over `GOLD_GATE_TABLES`:
  - every table a view reads must exist and contain every column the view uses (FAIL otherwise:
    the dashboard would break);
  - an empty table is a WARN, e.g. no comments before the first pulse wave;
  - `dq_audit_results` must have rows for the `batch_date`.
  The column contract is unit-tested against the column lists in `reporting/*_metrics.py`, so a
  renamed Gold column fails CI before it can break a view.
- **Same user for Airflow and Spark (UID 185):** both write to the bind-mounted `./lakehouse`.

### 7.2 Evidence (real data, 3–17 Dec 2026)
| Evidence | File |
| :--- | :--- |
| Full DAG green for Friday 2026-01-02 (Bronze, Bronze gate, HR Silver, Silver gate) | `docs/img/airflow_2026-01-02_graph_green.png` |
| Full DAG green for Monday 2026-01-05 with all Silver tasks wired (HR, clients, FX, CRM events, surveys) and the Gold placeholders | `docs/img/airflow_2026-01-05_full_silver_green.png` |
| Full DAG green for Saturday 2026-01-03 (no FX file) | `docs/img/airflow_2026-01-03_weekend_graph_green.png`, `docs/img/airflow_2026-01-03_details_success.png` |
| Sensor log: "fx_rates: 2026-01-03 is a weekend day, no file expected" | `docs/img/airflow_weekend_sensor_log.png` |
| Retry handling: `ingest_hr` try 1 killed (heartbeat), try 2 success | `docs/img/airflow_retry_ingest_hr.png` |
| Full 200-day Bronze backfill (chunked): `RESULT: ALL OK`, 4,522 PASS / 400 WARN / 0 FAIL, 83 min | `docs/img/bronze_200d_backfill_all_ok.png` |
| Full DAG green for 2026-01-14 including the first Gold task (NLP mart) and the real `dq_gold_gate` | `docs/img/airflow_2026-01-14_gold_nlp_green.png` |
| Silver finance on 200 days (chunked, ~70 min): 62,480 invoices = 61,832 valid + 648 orphans in quarantine; 101,491 expenses = 92,264 valid + 9,227 duplicates removed; 0 NULL `amount_eur`, 0 unparseable dates; net invoiced revenue EUR 354,424,355.10; `check_silver_finance_counts.py --start 2026-01-01 --end 2026-07-19` → `RESULT: ALL OK` | `docs/img/silver_finance_200d_all_ok.png` |
| Silver HR on 200 days: SCD2 as of 2026-07-19 = 1,200 employees / 1,399 versions, 113 terminated, timesheets reconciliation FAIL rows = 0, `check_silver_hr_counts.py` → `RESULT: ALL OK` | `docs/img/silver_hr_200d_all_ok.png` |
| Silver timesheets, CRM events and surveys on 200 days (`backfill_silver_days.py`, 167 min; timesheets + CRM ≈ 88 min): `check_coverage.py` → every daily Silver table `complete` (200 days; surveys 16 pulse days); timesheets 507,382 Bronze rows = 370,596 valid + 90,710 quarantined + 46,076 duplicates, 4,035 post-termination rows = raw Bronze count, reconciliation FAIL rows 0, `check_silver_hr_counts.py --start 2026-01-01 --end 2026-07-19` → `RESULT: ALL OK`; CRM 601,497 events, 0 quarantined; surveys 1,943 responses / 19,431 answers | `docs/img/silver_200d_coverage_complete.png` |
| All Gold marts rebuilt on 200 days after the Silver backfill (batch 2026-07-19): `gold_project_profitability` 5,600 rows = 800 projects × 7 months, 61,832 invoices and 370,596 timesheets reconciled, 0 timesheets without a point-in-time rate, net revenue EUR 354,424,355.44 (Silver 354,424,355.10, per-row rounding), labor cost EUR 60,758,510.57; `gold_department_finance` 294 rows, Σ `expense_count` 92,264 = `silver_expenses`; `gold_survey_comment_sentiment` 21,099 comments (8,709 positive / 7,658 neutral / 4,732 negative); Gold gate **24 PASS / 0 WARN / 0 FAIL** | `docs/img/gold_200d_gate_all_pass.png` |
| Full DAG green for 2026-07-19 (last dev day): all 26 tasks incl. Silver finance, `build_department_finance`, `build_survey_comment_sentiment` and the three gates; 1 h 44 min (Bronze ≈ 35, Silver ≈ 60, Gold + gates ≈ 8 min) | `docs/img/airflow_2026-07-19_full_finance_gold_green.png` |
| Full-pipeline idempotency: Airflow re-run (Clear) of 2026-07-19, `check_idempotency.py compare` → `RESULT: ALL OK`: 31 Delta tables identical (rows + content hash), DQ statuses identical, audit 9,238 → 9,238 rows | `docs/img/idempotency_2026-07-19_all_ok.png` |
| Reporting layer check (`refresh_reporting_layer`, PR #22) for 2026-07-19: the 4 Gold tables + `dq_audit_results` exist, have every column the views read and are non-empty, and the audit has 128 rows for the day → **16 PASS / 0 WARN / 0 FAIL**; `airflow tasks test medallion_daily_pipeline refresh_reporting_layer 2026-07-19` → `SUCCESS` | `docs/img/airflow_reporting_check_2026-07-19.png` |
| Re-run idempotency (Bronze days 1-14 re-run manually and again by Airflow: identical 25 metrics, `RESULT: ALL OK`, 0 FAIL; audit 338 → 374 PASS only because Airflow added reference-table checks for 3 more batch dates, see runbook §idempotency) | `docs/img/bronze_idempotency_rerun.png` |
| HR and CRM Gold marts on 200 days (16 Dec, PRs #25 and #27, batch 2026-07-19): `gold_hr_enps_analytics` 174 rows, 2 waves, 1,943 respondents (= all valid Silver responses), 99 leavers; `gold_employee_churn_features` 1,200 employees, 40 churned within the quarter, 990 wave-1 respondents (`features_leak_free` PASS); `gold_client_engagement` 188,326 rows, 601,497 events (= `silver_crm_events`), 300 clients, 200 days; Gold gate for the day (all 7 Gold tables) **54 PASS / 0 WARN / 0 FAIL** | `docs/img/view2_hr_enps.png`, `docs/img/view3_crm_engagement.png` |
| **Final full DAG run** for 2026-07-19 with every Gold mart wired (night 16→17 Dec, branch `feature/wire-all-gold`): all **23 tasks** green in **2 h 44 min 32 s** (22:30–01:15 UTC; Bronze ≈ 54 min, Silver ≈ 58 min, Gold + gates + reporting check ≈ 52 min); gates bronze 32 PASS / 2 WARN / 0 FAIL, silver 67 / 3 / 0, gold 54 / 0 / 0; `refresh_reporting_layer` (7 Gold tables + audit) **25 PASS / 0 WARN / 0 FAIL** | `docs/img/airflow_2026-07-19_all_gold_green.png`, `docs/img/airflow_2026-07-19_run_details.png` |
| **Final full-pipeline idempotency** (17 Dec): snapshot `before_final` → Airflow **Clear** of 2026-07-19 (the run above) → snapshot `after_final` → `check_idempotency.py compare` → **`RESULT: ALL OK (36 tables identical, audit statuses identical)`**: bronze 10, silver 10, silver_quarantine 9 and gold 7 tables identical (rows + content hash); DQ statuses bronze 4,534 PASS / 400 WARN, silver 7,628 PASS / 745 WARN / 2 FAIL (gate self-test rows, §6.3), gold 67 PASS; audit 13,376 → 13,376 rows | `lakehouse/_idempotency/before_final.json`, `after_final.json` (local, not in git) |

![DAG run 2026-01-05](img/airflow_2026-01-05_full_silver_green.png)
![DAG run 2026-01-02](img/airflow_2026-01-02_graph_green.png)
![Retry of ingest_hr](img/airflow_retry_ingest_hr.png)
![DAG run 2026-07-19](img/airflow_2026-07-19_full_finance_gold_green.png)
![Idempotency re-run 2026-07-19](img/idempotency_2026-07-19_all_ok.png)
![Silver coverage after the 200-day backfill](img/silver_200d_coverage_complete.png)
![Gold on 200 days, Gold gate](img/gold_200d_gate_all_pass.png)
![Reporting layer check in Airflow](img/airflow_reporting_check_2026-07-19.png)
![Final DAG run 2026-07-19: all 23 tasks green](img/airflow_2026-07-19_all_gold_green.png)
![Final DAG run 2026-07-19: run details (success, 02:44:32)](img/airflow_2026-07-19_run_details.png)

### 7.3 Reporting layer (`reporting/`)
- **Streamlit + DuckDB `delta_scan`** (`reporting/db.py`): DuckDB reads the Delta tables directly
  from the read-only mounted `./lakehouse`. There is no copy and no Spark in the UI container.
  Generic helpers: `read_delta_table`, `query_delta` (SQL with a `{table}` placeholder),
  `list_delta_tables`.
- **One module per view** in `reporting/views/` exposing `render()`, wired into the tabs of
  `reporting/app.py`. Metric logic is kept in pure pandas modules (e.g.
  `reporting/dq_metrics.py`) so it is unit-tested without Streamlit.
- **Views read only Gold and DQ tables** (rubric): View 1 Finance & Profitability (Role B, done),
  View 2 HR, Attrition & eNPS (Role A, done), View 3 CRM Engagement (Role C, done), View 4
  Pipeline & DQ Health (Role D, done). Screenshots of all four on the final 200-day data are at
  the end of this section.
- **Checked after every DAG run** by `refresh_reporting_layer` (§7.1): a missing Gold table or
  column stops the run at the end of the DAG instead of surfacing as a broken dashboard.
- **View 1 KPIs** (`reporting/views/finance.py`, logic in `reporting/finance_metrics.py`,
  definitions also shown in the app; sources `gold_project_profitability`,
  `gold_project_summary`, `gold_department_finance`):
  - invoiced revenue, credit notes, net revenue, point-in-time labor cost, gross margin and
    margin %, plus a monthly chart of all four amounts;
  - top/bottom N projects by gross margin over the selected months;
  - budget burn = labor cost so far ÷ budget: projects per band (< 25 % … > 100 %) and the
    projects with the highest burn;
  - department expenses by category and billable utilization per department;
  - filters: month range, client, project status, department.
  Percentages are recomputed from the filtered sums, never averaged over rows. Margin % is shown
  only when net revenue > 0, because a loss with negative net revenue would otherwise show as
  e.g. "+124 %". Headcount and hours repeat on every category row of
  `gold_department_finance`, so they are counted once per department-month.
  Evidence (batch 2026-01-14, days 1–14): net revenue EUR 25.26 M = `silver_invoices`, labor
  EUR 4.38 M, margin 82.66 %, 1 project over budget, utilization 82–88 % in all 6 departments.

![View 1 Finance & Profitability: KPIs and monthly chart](img/view1_finance_kpis.png)
![View 1 Finance & Profitability: budget burn](img/view1_finance_budget_burn.png)
![View 1 Finance & Profitability: department expenses and utilization](img/view1_finance_departments.png)
- **View 2 KPIs** (`reporting/views/hr.py`, logic in `reporting/hr_metrics.py`, definitions
  also shown in the app; sources `gold_hr_enps_analytics`, `gold_employee_churn_features`,
  `gold_survey_comment_sentiment`):
  - company eNPS, respondents, % promoters / detractors, voluntary and involuntary attrition of
    the selected wave's cohort (whether its quarter is complete is shown);
  - eNPS by department for the selected wave and wave-over-wave per department;
  - Q02–Q10 driver averages per wave (weighted by the number of answers);
  - attrition by department and work mode (wave cohort) and churn by compa-ratio band
    (< 0.85 … ≥ 1.15, Day-17 cohort, `churned_within_quarter`);
  - filters: wave, department, seniority, work mode; the NLP comment section follows with its
    own filters (wave, department, topic, sentiment, text search).
  eNPS and attrition are recomputed from the filtered counts, never averaged over rows.
  Evidence (final data, batch 2026-07-19, Wave 2): eNPS −69.5, 953 respondents, 6.72 %
  promoters / 76.18 % detractors, voluntary attrition 4.92 %, involuntary 0.58 %.
- **View 3 KPIs** (`reporting/views/crm.py`, logic in `reporting/crm_metrics.py`, definitions
  also shown in the app; source `gold_client_engagement`):
  - events, `VIP_CORP_001` share (VIP events ÷ all selected events), average API latency
    (weighted by the number of calls, never an average of daily averages), critical support
    tickets, pipeline ARR change (signed Σ of contract renewals), active clients;
  - events by client tier and event type, `VIP_CORP_001` vs. all other clients per event type;
  - trends: API latency per day, critical tickets per day, ARR change by tier, busiest clients;
  - filters: event date range, client tier, event type.
  Evidence (final data, 200 days): 601,497 events, `VIP_CORP_001` 45.03 %, avg API latency
  421 ms, 23,918 critical tickets, 300 active clients.
- **View 4 KPIs** (definitions also shown in the app):
  - checks executed, PASS/WARN/FAIL, pass rate;
  - rows ingested per day = Σ `total_count` of Bronze `non_empty_partition`;
  - rows valid/quarantined per day from the Silver `quarantine_ratio_*` checks;
  - quarantine % per table with the 8 % line;
  - failures by rule & table;
  - quarantine reasons (`unnest(dq_reasons)` over `silver_quarantine/*`);
  - run history with gate outcome (BLOCKED if a run has a FAIL).
  The audit keeps the latest run per `(batch_date, layer, table)`, so re-runs never double-count.
  Evidence (final data, 17 Dec): 13,376 checks, 12,229 PASS / 1,145 WARN / 2 FAIL (the gate
  self-test rows, §6.3), pass rate 91.4 %; the final DAG run `manual__2026-07-19…` shows
  153 PASS / 5 WARN / 0 FAIL over 27 tables, gate outcome PASSED.

![View 2 HR: eNPS KPIs, eNPS by department and wave over wave](img/view2_hr_enps.png)
![View 2 HR: Q02–Q10 drivers and attrition breakdown (department, work mode, compa ratio)](img/view2_hr_drivers_attrition.png)
![View 3 CRM: KPIs and event volume by tier and event type](img/view3_crm_engagement.png)
![View 3 CRM: latency, critical tickets, ARR change and busiest clients](img/view3_crm_trends.png)
![View 4 DQ health: KPIs and daily rows ingested vs. quarantined](img/view4_dq_health.png)
![View 4 DQ health: quarantine ratio per Silver table with the 8 % line](img/view4_quarantine_ratio.png)
![View 4 DQ health: failures by rule & table](img/view4_dq_failures.png)
![View 4 DQ health: quarantine reasons](img/view4_quarantine_reasons.png)
