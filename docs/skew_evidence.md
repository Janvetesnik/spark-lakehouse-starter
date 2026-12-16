# Skew evidence: `silver_crm_events` client join (task C2)

## The problem
`VIP_CORP_001` owns 19,151 of 42,507 CRM events on days 1-14 (**45.05 %**). A shuffle join on
`client_id` sends every row with the same key to the same task, so one task receives almost half
of the data while the others finish early.

## The strategy
The `clients` dimension is tiny (300 rows), so `silver_crm_events` **broadcasts it**
(`F.broadcast(clients)`): every executor holds a copy and the large events side is never
shuffled for the join. This is the default of `transform_crm_events.py`
(`--skew-strategy broadcast`). `--skew-strategy baseline` forces the skewed sort-merge join
(`hint("merge")`) so both variants can be measured.

## How it was measured
`scripts/skew_benchmark.py` runs the same query in both modes on the real days 1-14 data
(events joined with clients, then grouped by tier and event type). The events are replicated
50x (2,125,350 rows) so the stages run long enough to measure; replication multiplies rows but
keeps the key distribution, so the skew is unchanged. Baseline mode also disables AQE and
broadcast joins. Each mode was run twice. Metrics come from the Spark History Server
(`http://localhost:18080`) via `scripts/skew_metrics.py`.

## Results (2-core local worker, 8 shuffle partitions)

| mode | wall time (s) | total shuffle read (KB) | join stage tasks | shuffle read per task min / median / max (KB) | max / median read |
|---|---:|---:|---:|---|---:|
| baseline (skewed shuffle join) | 39.2 / 42.9 | 3,558 | 8 | 102 / 122 / **875** | **7.2x** |
| broadcast (optimized) | 35.6 / 41.6 | 30 | no join shuffle | n/a (final count only, <= 3 KB) | n/a |

- **Skew shows up in the baseline:** one of 8 tasks reads 875 KB, 7.2x the median, and runs
  4.1-4.7x longer than the median task (task time max / median).
- **Broadcast removes the shuffle:** total shuffle read drops from 3,558 KB to 30 KB (about
  118x less). No task can be overloaded because the join happens where the data already is.
- **Wall time did not improve at this size** (about 36-43 s both ways, within run-to-run noise).
  With 2 worker cores and about 2 million rows the skewed task is still short. The benefit
  grows with data size; this run shows the cause (uneven tasks, shuffle volume), not a
  speed-up. A 200-day run (about 600k events before replication) would show it better.
- The broadcast run's "task time max / median" (15.8-19.0) belongs to the final aggregation
  stage and is startup noise; it is not skew of the join.

## Reproduce
```
docker compose exec spark-master spark-submit --master spark://spark-master:7077 /opt/workspace/scripts/skew_benchmark.py --mode baseline
docker compose exec spark-master spark-submit --master spark://spark-master:7077 /opt/workspace/scripts/skew_benchmark.py --mode broadcast
python scripts/skew_metrics.py
```

## Spark History Server screenshots

**Baseline: skewed shuffle join, stage 18** (`app-20261203150829-0031`,
`http://localhost:18080/history/app-20261203150829-0031/stages/stage/?id=18&attempt=0`).
The task summary of the 8 reduce tasks: median 121.6 KiB / 141,886 records, **max 875.4 KiB /
1,094,637 records**. The largest task reads about 7x the median and about 51 % of the 2,125,650
shuffled records of the stage: that is the `VIP_CORP_001` key on one partition. Task duration
ranges from 60 ms (min) over 0.1 s (median) to 0.4 s (max).

![Baseline stage 18: Summary Metrics for 8 completed tasks](img/skew_baseline_stage18_summary.png)

**Broadcast: optimized, stage list** (`app-20261203150911-0032`,
`http://localhost:18080/history/app-20261203150911-0032/stages/`). No stage joins events by
shuffling them: the visible Shuffle Read / Write values are bytes to a few KiB (59 B, 2.2 KiB).
The screenshot shows the first 7 of the 18 completed stages, newest first; the rest are Delta
log reads. The complete numbers of all stages come from the History Server API
(`scripts/skew_metrics.py`): the largest shuffle read or write of the whole broadcast run is
19.2 KiB (Delta log), against 1,757.6 KiB read and 1,754.2 KiB written by the baseline join
(stages 18 and 16).

![Broadcast run: stage list with Shuffle Read / Write](img/skew_broadcast_stages.png)
