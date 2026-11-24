# Keeping an Iceberg lakehouse fast under continuous ingest

**Scheduled compaction every 20 micro-batches cut SLA-violating windows from 92% to 8% and p95 query latency by 26%** on an Apache Iceberg table that receives inserts, updates and late-arriving rows every 30 seconds, measured with the 13 Star Schema Benchmark (SSB) queries on Trino.

The project builds a small lakehouse on one laptop (MinIO + Iceberg JDBC catalog + Spark + Trino), loads SSB, streams micro-batch `MERGE INTO` writes into the fact table, and measures how query latency degrades and which table-layout and maintenance techniques bring it back under an SLA.

## Architecture

```mermaid
flowchart LR
    dbgen["ssb-dbgen<br/>(SSB data generator)"] -->|.tbl files| spark
    subgraph compute
        spark["Spark 4.1 + Iceberg 1.12<br/>initial load · micro-batch MERGE INTO · compaction"]
        trino["Trino 484<br/>13 SSB queries"]
    end
    spark -->|Parquet data + delete files| minio[("MinIO<br/>S3 object storage")]
    trino -->|read| minio
    spark <-->|commit / load table metadata| pg[("Postgres<br/>Iceberg JDBC catalog")]
    trino <-->|load table metadata| pg
    bench["bench/run_queries.py<br/>latency per query → CSV"] -->|SQL| trino
    bench --> csv["results/*.csv<br/>p95 per 5-min window"]
```

| Component | Version | Role |
|---|---|---|
| MinIO | `pgsty/minio:RELEASE.2026-08-04T00-00-00Z` | S3-compatible storage for data, delete and metadata files |
| Postgres | `postgres:16.15` | Iceberg JDBC catalog (atomic compare-and-swap commits) |
| Spark | 4.1.4 (Scala 2.13, Java 17), Iceberg 1.12.0, `local[4]` | Initial load, micro-batch ingest, `rewrite_data_files` |
| Trino | 484, single node, 9 GB container limit | Query engine under test |
| ssb-dbgen | `eyalroz/ssb-dbgen` @ `ae1e254` | Generates SSB data at a given scale factor |

All images are pinned to exact tags so the runs can be reproduced.

## Problem and setup

**Data.** SSB at scale factor 1: `lineorder` fact table (6,001,173 rows) and four dimensions (`customer`, `part`, `supplier`, `date`). The initial layout is deliberately untuned: no partitioning, no sort order, 5 Parquet files of about 26 MB.

**Ingest.** `spark/jobs/microbatch.py` runs one `MERGE INTO lineorder` every 30 seconds for one hour (120 batches of 10,000 rows), keyed on (`lo_orderkey`, `lo_linenumber`):

- 70% new orders dated "today" (the business clock advances one day per batch),
- 25% updates to existing rows (new discount and ship mode, revenue recomputed), sampled across the whole table,
- 5% late-arriving rows, 1–365 days old.

Batches are generated with deterministic seeds, so every experiment receives exactly the same writes. The table uses Iceberg format v2 with **merge-on-read**, so updates produce position delete files instead of rewriting data files.

**Measurement.** `bench/run_queries.py` runs the 13 SSB queries in a loop on Trino for the same hour and logs every latency. The metric is **p95 latency per 5-minute window**.

**SLA.** 1.5 × the p95 of the clean table with no ingest running: 1.5 × 0.388 s = **0.582 s per window**. The clean-table p95 varies about 4% between runs, so the 50% margin is far above noise. A 2× SLA was the first choice but was too loose for interactive BI and did not separate the designs:

| SLA factor | Threshold | Baseline windows over SLA |
|---|---|---|
| 1.5× | 0.582 s | 12/13 (92%) |
| 2× | 0.776 s | 1/13 (8%) |
| 2.5× | 0.970 s | 0/13 (0%) |

Each experiment starts from the same clean snapshot (Iceberg tag `sf1_clean`, restored with `rollback_to_snapshot`), and an environment check (clean table, 10 rounds, p95 within 4% of 0.388 s) runs before every experiment.

## Findings

### 1. Without maintenance, the table degrades steadily

After one hour of ingest with no maintenance:

| | Start | After 120 batches |
|---|---|---|
| Data files | 5 | 125 |
| Delete files | 0 | 123 |
| Rows marked deleted | 0 | 300,000 |
| Average data file size | 26 MB | 1.4 MB |
| `MERGE` time (10-batch average) | 3.4 s | 7.9 s |

p95 per window climbed from 0.52 s to 0.83 s, and **12 of 13 windows violated the SLA**.

Two causes add up. Measured on the degraded table with ingest stopped, p95 was 0.569 s, which is **47% above the clean table** from small files and delete files alone. Running ingest at the same time adds CPU contention on top: even in the first window, when the table was still almost clean, p95 was already 0.52 s.

### 2. Compaction every 20 batches keeps p95 flat

The ingest job pauses every 20 batches and runs `rewrite_data_files` (binpack, 32 MB target, `delete-file-threshold = 1`, `remove-dangling-deletes = true`). There is a single writer, so ingest and compaction never conflict at commit time.

| | Baseline | Compaction every 20 batches |
|---|---|---|
| **Windows over SLA** | **12/13 (92%)** | **1/13 (8%)** |
| p95, whole hour | 0.718 s | 0.528 s (−26%) |
| p50, whole hour | 0.356 s | 0.299 s (−16%) |
| p95 per window | 0.52 → 0.83 s, rising | 0.50–0.53 s, flat |
| `MERGE`, last 20 batches | 7.63 s | 3.64 s (−52%) |

Every query got 14–24% faster at the median. All 6 compactions succeeded and took 6.8–9.1 s each.

Two costs remain:
- **Write amplification of about 30×.** Updates are spread over the whole table, so every original file collects deletes, and each compaction rewrites the entire table (about 140 MB) to absorb about 5 MB of new data. Compaction time therefore grows with table size, not with ingest volume.
- **A blind spot in the SLA metric.** Queries that ran during compaction had a p95 of 0.81 s, well over the SLA, but they were only 1.6% of samples, below the 5% that a p95 can see. A p99 or a shorter window would expose them.

### 3. Partitioning by year helps most queries but hurts the tail

On top of compaction, `lineorder` was partitioned by year (`truncate(10000, lo_orderdate)`, because the date is stored as an `INT yyyymmdd`). SSB queries filter through the `date` dimension, so pruning only happens through Trino's dynamic filtering. `EXPLAIN ANALYZE` confirmed it: Q1.1 read 908,288 `lineorder` rows instead of 6,001,173.

With no ingest, the partitioned table was 12% faster at p95 (0.339 s vs 0.387 s). **Under ingest the result flipped** (first 100 batches, compared with compaction alone):

| | Compaction only | + partition by year |
|---|---|---|
| p50 | 0.299 s | 0.267 s (−11%) |
| p95 | 0.529 s | 0.570 s (+8%) |
| Data / delete files before each compaction | 24 / 22 | 140 / 100 |
| p95, second half of each compaction cycle | 0.531 s | 0.597 s (over SLA) |

Updates and late rows touch every year, so each batch writes one small file per partition: 7 files instead of 1. Queries that read one year (Q1.x, Q3.4) got 16–26% faster. Q4.1 (all years) and Q4.2 (the two most recent and most frequently written years) got 17–25% slower at p95, and those two queries make up about 90% of the slowest 5% of samples. **Partitioning is not free when ingest touches every partition; it needs more frequent compaction, or an ingest pattern concentrated on recent partitions.**

### 4. Sorting only pays off with small row groups, and small row groups cost more

Iceberg writes 128 MB row groups by default (measured before compression), so every 20 MB year file had a single row group and sorting alone could not skip anything. With a 2 MB row group and a sort by `lo_orderdate` (each file became 25 row groups of about 15 days), Q1.3 (one week) read **24× fewer rows**: 37,347 instead of about 910,000.

It was only 3% faster. Meanwhile, queries that scan many partitions became **60–120% slower**, because the number of row groups, and therefore Trino splits and small S3 reads, grew from 7 to 165. Static p95 went from 0.339 s to 0.564 s, so this design was not carried forward. At this data size, skipping data barely matters: the fixed cost of planning, scheduling and waiting for dynamic filters dominates latency. The same effect explains why Q1.1 read 7× fewer rows on the partitioned table but was only 23% faster.

## Limitations and what would change in production

- **One machine.** Spark ingest and Trino share the same CPU, and even with compaction, p95 under ingest stayed about 33% above the idle baseline. In production, ingest and maintenance would run on a separate cluster from BI queries; separating compute from storage is the point of a lakehouse.
- **Memory.** The Trino image sizes its heap at 80% of available RAM by default. Running it next to Spark on a 15 GB Docker VM got Trino OOM-killed, so it is now capped at 9 GB (`mem_limit`) and the WSL2 VM is raised to 22 GB.
- **Full-table compaction does not scale.** Rewriting every file that has a delete costs about 30× the ingested data here. At larger scale, compaction should be incremental: compact only small files or hot partitions, raise `delete-file-threshold`, or use `rewrite_position_delete_files`. The trade-off is that queries must still apply some delete files.
- **Small data.** At SF1, fixed per-query overhead hides most of the benefit of data skipping. Partitioning and sorting are expected to matter more on larger tables.
- **Ingest assumptions drive the partitioning result.** Updates are sampled uniformly over 7 years of data. If updates concentrate on recent orders, as they usually do, only one or two partitions get small files and partitioning should do better.
- **Unexplained anomaly.** In the last 9 minutes of the partitioning run, `MERGE` time doubled and query p50 jumped for no identified reason. The comparison above therefore uses the first 100 batches.

## Reproduce

Requirements: Docker Desktop with about 22 GB available to the Docker VM, and Python 3.12 for the benchmark client.

```bash
# 1. Infrastructure
cp .env.example .env                      # then set real passwords
docker compose up -d                      # MinIO, Postgres, Spark, Trino
# create the bucket "warehouse" in the MinIO console: http://localhost:9001

# 2. Generate and load SSB SF1
docker compose run --rm ssb-dbgen 1
docker compose exec spark /opt/spark/bin/spark-submit --master "local[4]" --driver-memory 4g \
  /opt/spark/jobs/load_ssb.py 1
```

```sql
-- 3. In spark-sql (docker compose exec spark /opt/spark/bin/spark-sql): merge-on-read and a restore point
ALTER TABLE lakehouse.ssb.lineorder SET TBLPROPERTIES (
  'format-version' = '2',
  'write.merge.mode' = 'merge-on-read',
  'write.update.mode' = 'merge-on-read',
  'write.delete.mode' = 'merge-on-read');
ALTER TABLE lakehouse.ssb.lineorder CREATE TAG sf1_clean;
```

```bash
# 4. Benchmark client
python -m venv .venv && .venv/Scripts/activate    # source .venv/bin/activate on Linux/macOS
pip install -r bench/requirements.txt
python bench/run_queries.py --label clean --rounds 10 --out results/clean.csv
python bench/p95.py results/clean.csv --sla 0.582

# 5. One experiment: ingest and queries in parallel for one hour
#    baseline: omit --compact-every; compaction: --compact-every 20 --compact-target-mb 32
docker compose exec spark /opt/spark/bin/spark-submit --master "local[4]" --driver-memory 4g \
  /opt/spark/jobs/microbatch.py --table lakehouse.ssb.lineorder --label exp1a \
  --batches 120 --compact-every 20 --compact-target-mb 32 --log /results/ingest-exp1a.csv
python bench/run_queries.py --label exp1a --duration 60 --out results/queries-exp1a.csv   # second terminal
python bench/p95.py results/queries-exp1a.csv --sla 0.582

# 6. Restore the table between experiments (spark-sql)
#    CALL lakehouse.system.rollback_to_snapshot('ssb.lineorder', <snapshot id of tag sf1_clean>);
#    CALL lakehouse.system.expire_snapshots(table => 'ssb.lineorder', older_than => TIMESTAMP '<now>', retain_last => 1);
```

<details>
<summary>Partitioned table for finding 3</summary>

```sql
CREATE NAMESPACE IF NOT EXISTS lakehouse.ssb_year;
CREATE TABLE lakehouse.ssb_year.lineorder USING iceberg
PARTITIONED BY (truncate(10000, lo_orderdate))
TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'merge-on-read',
               'write.update.mode' = 'merge-on-read', 'write.delete.mode' = 'merge-on-read')
AS SELECT * FROM lakehouse.ssb.lineorder VERSION AS OF 'sf1_clean';
-- customer, part, supplier, `date`: CREATE TABLE ... AS SELECT * FROM lakehouse.ssb.<table>
ALTER TABLE lakehouse.ssb_year.lineorder CREATE TAG sf1_year_clean;
```

Run the benchmark with `--schema ssb_year` and the ingest job with `--table lakehouse.ssb_year.lineorder`.
</details>

## Repository layout

```
docker-compose.yml        MinIO, Postgres, Spark, Trino, ssb-dbgen
spark/Dockerfile          Spark 4.1.4 + Iceberg runtime, AWS bundle, Postgres JDBC driver
spark/spark-defaults.conf Iceberg JDBC catalog and S3FileIO settings
spark/jobs/load_ssb.py    Load SSB .tbl files into Iceberg
spark/jobs/microbatch.py  Micro-batch MERGE INTO with optional interleaved compaction
trino/catalog/            Trino Iceberg catalog
ssb/                      ssb-dbgen image and generation script
bench/queries/            The 13 SSB queries
bench/run_queries.py      Query loop, one CSV row per query execution
bench/p95.py              p50/p95 overall and per 5-minute window against an SLA
results/                  Raw CSV logs and per-experiment notes (notes are in Vietnamese)
```
