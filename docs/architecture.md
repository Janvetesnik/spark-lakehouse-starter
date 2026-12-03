# Lakehouse Architecture Design Document

> **Instructions:** Complete each section below as you design and build your Medallion Lakehouse pipeline. Replace all `<!-- TODO: ... -->` placeholders with your concrete implementation choices, schema conventions, and Spark UI evidence. Refer to [`STUDENT_ASSIGNMENT.md`](./STUDENT_ASSIGNMENT.md) and [`SANITY_CHECKS.md`](./SANITY_CHECKS.md) for requirements.

---

## 1. System & Medallion Architecture Diagram

<!-- TODO: Expand this Mermaid diagram to reflect all 10 Bronze tables, your Silver cleansed & quarantine tables, the 5 Gold marts, DQ gates, Airflow orchestration, and the Streamlit/DuckDB reporting layer. -->

```mermaid
flowchart LR
    Landing["Landing Zone (./data/landing)"] --> Bronze["Bronze Layer (Delta - Raw)"]
    Bronze --> DQBronze{"DQ Bronze Gate"}
    DQBronze --> Silver["Silver Layer (Delta - Conformed)"]
    DQBronze --> Quarantine["Silver Quarantine (Delta)"]
    Silver --> DQSilver{"DQ Silver Gate"}
    DQSilver --> Gold["Gold Layer (5 Data Marts)"]
    DQSilver --> Audit["dq_audit_results (Delta)"]
    Gold --> DQGold{"DQ Gold Gate"}
    DQGold --> Reporting["Reporting Layer (Streamlit + DuckDB)"]
```

---

## 2. Storage Format & Partitioning Strategy

<!-- TODO: Document your Delta Lake directory structure, partitioning keys, and idempotent write strategy (e.g., overwrite vs. replaceWhere / Delta MERGE / delete+append by _batch_date). -->

| Layer | Path Pattern | Partition Column(s) | Write / Idempotency Strategy |
| :--- | :--- | :--- | :--- |
| **Bronze (Full Load)** | `lakehouse/bronze/<table>` | None | Overwrite snapshot |
| **Bronze (Daily Batch)** | `lakehouse/bronze/<table>` | `_batch_date` | <!-- TODO: e.g. replaceWhere or delete + append --> |
| **Silver (daily facts, e.g. `silver_timesheets`)** | `lakehouse/silver/<table>` | `_batch_date` | `replaceWhere _batch_date = D` (only the processed day is replaced) |
| **Silver (`silver_employees_scd2`)** | `lakehouse/silver/silver_employees_scd2` | None (~1.4k rows) | Full overwrite, rebuilt from all Bronze snapshots `<= D` (as-of rebuild) |
| **Silver Quarantine** | `lakehouse/silver_quarantine/<table>` | `_batch_date` | Delete `_batch_date` + append |
| **Gold** | `lakehouse/gold/<table>` | <!-- TODO --> | <!-- TODO --> |
| **DQ Audit** | `lakehouse/dq/dq_audit_results` | `batch_date` | Delete `(batch_date, layer, table_name)` + append |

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

## 4. Near-Duplicate Tie-Breaker Policy

<!-- TODO: Document your deterministic tie-breaker rule (`Window.partitionBy(id).orderBy(...)`) for resolving exact and near-duplicates in `timesheets` (`ts_id`), `expenses` (`exp_id`), and `employee_surveys` (`survey_id`). Explain why it is deterministic across re-runs. -->

| Dataset | Business Key | Tie-Breaker Ordering Rule | Rationale |
| :--- | :--- | :--- | :--- |
| `timesheets` | `ts_id` | 1) row passing all quarantine rules first, 2) `hours` asc, 3) `project_id`, `work_date`, `emp_id` asc (NULLs last), 4) `_source_file`. A `ts_id` already delivered in an earlier Bronze batch is a late duplicate (first delivery wins). | A valid version of a near-duplicate beats an invalid one (`hours = 25` vs `6`), then the "lowest valid positive value" rule from SANITY_CHECKS. All keys are row content, so the winner never depends on file order; remaining ties are identical rows. Preferring valid versions should put days 1-14 at the upper end of the official 26,709-26,711 range (checked by `scripts/check_silver_hr_counts.py`). |
| `expenses` | `exp_id` | <!-- TODO --> | <!-- TODO --> |
| `employee_surveys` | `survey_id` | <!-- TODO --> | <!-- TODO --> |

---

## 5. Spark Shuffle Skew Analysis (`crm_events` — `VIP_CORP_001`)

`VIP_CORP_001` accounts for roughly **45%** of all `crm_events` rows, causing severe skew during distributed joins/aggregations against `silver_clients`.

<!-- TODO: Document:
1. Baseline skewed run behavior (what went wrong / long tail task durations).
2. Skew mitigation technique implemented (e.g., Broadcast Join, Spark AQE skew join, or Key Salting — explain why and include Spark configs/salting factor).
3. Before vs. After metrics from the Spark UI / Spark History Server (`http://localhost:18080`).
4. Embed or link Spark UI screenshots saved under `docs/images/` (do not commit huge binaries if avoidable; keep compressed PNGs small).
-->

### Before vs. After Skew Mitigation Metrics

| Metric | Unoptimized (Skewed Shuffle Join) | Optimized (Your Strategy) |
| :--- | :---: | :---: |
| **Strategy / Config** | Sort-Merge Join (default) | <!-- TODO --> |
| **Stage Duration** | <!-- TODO --> | <!-- TODO --> |
| **Max Task Duration vs. Median** | <!-- TODO --> | <!-- TODO --> |
| **Max Shuffle Read Size per Task** | <!-- TODO --> | <!-- TODO --> |
| **Spill (Memory / Disk)** | <!-- TODO --> | <!-- TODO --> |

### Spark UI Screenshots

<!-- TODO: Add screenshots showing stage task summary / event timeline before and after optimization. -->
- **Baseline (Skewed):** `<!-- TODO: add screenshot link -->`
- **Optimized:** `<!-- TODO: add screenshot link -->`

---

## 6. Data Quality & Quarantine Architecture

<!-- TODO: List all Hard (`severity = ERROR`) and Soft (`severity = WARN`) checks implemented across Bronze, Silver, and Gold, along with quarantine routing rules and threshold justifications. -->

| Layer | Table | Check Name | Severity | Rule / Threshold | Action on Failure |
| :--- | :--- | :--- | :---: | :--- | :--- |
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

**Quarantine routing (`silver_quarantine/timesheets`, `dq_reasons`):** `missing_project_id`,
`non_positive_hours`, `hours_over_24`, `post_termination` (termination date from the current
`silver_employees_scd2` version as of D), plus `missing_ts_id`, `missing_emp_id`,
`missing_work_date`, `missing_hours`. One row can carry several reasons.

---

## 7. Orchestration & Reporting Layer Design

<!-- TODO: Summarize your Airflow DAG schedule, task dependencies, retry/timeout policies, Gold mart refresh pattern, and how DuckDB reads Delta tables in Streamlit. -->
