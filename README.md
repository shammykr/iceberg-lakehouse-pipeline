# Iceberg Lakehouse Pipeline

A small analytical pipeline that streams order events from Kafka into Apache
Iceberg tables on S3-compatible storage (MinIO) with Spark. Raw events land in
an append-only table; a batch step deduplicates them and upserts them into a
query-ready table with `MERGE INTO`. Each batch goes through a
write-audit-publish gate, so a bad batch never becomes visible on `main`.

**Stack:** Python 3.11, PySpark 3.5.7 (Structured Streaming + Spark SQL),
Apache Iceberg 1.10.1 with a REST catalog, Kafka 3.9 (KRaft), MinIO, Docker Compose.

## Architecture

```
 pipeline.generator         pipeline.ingest                    pipeline.upsert
 ┌──────────────┐  JSON   ┌──────────────────┐  append   ┌──────────────────────┐
 │ order events │ ──────▶ │ Kafka  "orders"  │ ────────▶ │ lake.db.orders_raw   │
 │ + duplicates │         └──────────────────┘ Structured│ (every record, as-is)│
 │ + invalid    │                              Streaming └──────────┬───────────┘
 └──────────────┘                                                   │ incremental read
                                                                    │ drop keyless rows,
                                                                    │ latest event per order
                                                                    ▼
                         ┌───────────────── lake.db.orders ─────────────────────┐
                         │  WRITE   MERGE INTO on branch audit_<ts>             │
                         │  AUDIT   nulls / duplicate keys / amount range       │
                         │  PUBLISH fast_forward main -> branch (only if pass)  │
                         └──────────────────────────────────────────────────────┘
                                                   │
          pipeline.maintenance: rewrite_data_files + expire_snapshots

 Iceberg REST catalog (table metadata)  ──  MinIO bucket s3://warehouse (data + metadata files)
```

| Path | What it does |
|---|---|
| `pipeline/generator.py` | Writes order events to Kafka from a fixed order-id pool, with ~5% duplicate deliveries and ~1% malformed rows (truncated JSON or no `order_id`). `--bad-batch` adds rows with negative amounts and null customers. |
| `pipeline/ingest.py` | Structured Streaming job: Kafka → `lake.db.orders_raw`. Lands every record, keeping the original `payload` and Kafka partition/offset. |
| `pipeline/upsert.py` | Reads raw snapshots added since the last run, keeps the latest event per order, `MERGE INTO lake.db.orders` on an audit branch, runs checks, and fast-forwards `main` only if they pass. |
| `pipeline/quality.py` | The audit checks: nulls in required columns, duplicate `order_id`s, `amount` outside `[0, 10000]`. |
| `pipeline/maintenance.py` | Data file compaction (`rewrite_data_files`) and snapshot expiration (`expire_snapshots`). |
| `pipeline/tables.py` | Table DDL and the event schema. |
| `demo/schema_evolution_time_travel.py` | Adds a column to a copy of the orders table and queries the pre-change snapshot. |
| `bench/compaction.py` | Small-file vs. compacted query latency benchmark. |

### Write-audit-publish

The orders table has `write.wap.enabled=true`. For each batch the upsert job:

1. creates branch `audit_<UTC timestamp>` from `main`,
2. sets `spark.wap.branch` so `MERGE INTO` commits to that branch only,
3. runs the checks against `lake.db.orders VERSION AS OF 'audit_<ts>'`,
4. if all pass, calls `system.fast_forward('db.orders', 'main', 'audit_<ts>')`
   and drops the branch; otherwise leaves `main` untouched and keeps the branch
   for inspection, and the job exits with status 1.

The last processed raw snapshot id is stored as the table property
`pipeline.last-raw-snapshot-id`. It advances after a failed batch too, so one
bad batch does not hold back later ones; its rows stay on the kept branch
(and in the raw table) for investigation.

## How to run

Requires Docker with ~6 GB of memory available.

```bash
docker compose up -d --build        # MinIO, bucket init, REST catalog, Kafka, Spark container

# 1. Produce events and land them in the raw table
docker compose exec spark python -m pipeline.generator --events 5000
docker compose exec spark python -m pipeline.ingest --available-now
#    (drop --available-now to keep the stream running, with a 10 s trigger)

# 2. Upsert into the query-ready table through the WAP gate
docker compose exec spark python -m pipeline.upsert

# 3. A bad batch is blocked
docker compose exec spark python -m pipeline.generator --events 1000 --bad-batch
docker compose exec spark python -m pipeline.ingest --available-now
docker compose exec spark python -m pipeline.upsert   # prints BLOCKED, main unchanged

# 4. Maintenance
docker compose exec spark python -m pipeline.maintenance --table lake.db.orders
docker compose exec spark python -m pipeline.maintenance --table lake.db.orders_raw --retain-last 20

# 5. Schema evolution + time travel demo
docker compose exec spark python demo/schema_evolution_time_travel.py

# 6. Benchmark
docker compose exec spark python bench/compaction.py
```

MinIO console: http://localhost:9001 (admin / password). Spark UI while a job runs: http://localhost:4040.

The upsert job reads the raw table incrementally from its last processed
snapshot, so don't expire raw snapshots past that point; keep `--retain-last`
generous on `orders_raw`.

### Sample upsert output

```
raw rows: 1078, dropped without key: 11, duplicates/superseded: 290, to merge: 777
  check null_required          violations=11     FAIL
  check duplicate_keys         violations=0      PASS
  check amount_out_of_range    violations=11     FAIL
BLOCKED: checks failed, main unchanged; batch kept on branch 'audit_20261228_211136'
lake.db.orders rows on main: 1829
```

## Results

`bench/compaction.py` with defaults: 2,000,000 rows written as 100 commits of
8 files each (800 data files, ~15 KB each), then compacted with
`rewrite_data_files` (128 MB target). The query is a filtered `GROUP BY status`
aggregate; 3 warm-up runs, then the median of 15 timed runs. Spark runs in
`local[*]` mode in a Docker container (10 vCPUs, 7.7 GB RAM) on an Apple
Silicon Mac, reading from MinIO on the same host.

| | Data files | Median query latency |
|---|---:|---:|
| Before compaction | 800 | 578 ms |
| After compaction | 1 | 282 ms |

About a 2.0x speedup (range before: 449–741 ms, after: 265–376 ms).
Compaction itself took 1.7 s. Raw timings are in `bench/results.json`. With
everything on one machine there is no real network latency to object storage,
so a remote S3 bucket would likely show a larger gap from per-file request
overhead; these numbers only describe this local setup.
