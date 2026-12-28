"""Benchmark: query latency on many small files vs. after compaction.

Creates lake.bench.orders_small through many small appends (like a streaming
job committing every few seconds), times a fixed aggregate query, runs the
same compaction used by `pipeline.maintenance`, then times the query again.

    python bench/compaction.py
    python bench/compaction.py --rows 2000000 --commits 100 --files-per-commit 8 --runs 15
"""

import argparse
import json
import statistics
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pipeline.maintenance import compact, data_file_count
from pipeline.spark import get_spark

TABLE = "lake.bench.orders_small"
QUERY = f"""
    SELECT status, count(*) AS orders, sum(amount) AS revenue
    FROM {TABLE}
    WHERE amount > 100
    GROUP BY status
"""


def build_small_files(spark: SparkSession, rows: int, commits: int, files_per_commit: int) -> None:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bench")
    spark.sql(f"DROP TABLE IF EXISTS {TABLE} PURGE")
    spark.sql(f"""
        CREATE TABLE {TABLE} (
            order_id BIGINT, customer_id BIGINT, amount DECIMAL(10, 2),
            status STRING, updated_at TIMESTAMP
        ) USING iceberg TBLPROPERTIES ('format-version' = '2')
    """)
    per_commit = rows // commits
    statuses = F.array(*[F.lit(s) for s in ["created", "paid", "shipped", "delivered", "cancelled"]])
    for i in range(commits):
        start = i * per_commit
        (
            spark.range(start, start + per_commit, numPartitions=files_per_commit)
            .select(
                F.col("id").alias("order_id"),
                (F.col("id") % 5000).alias("customer_id"),
                (F.rand(i) * 2000).cast("decimal(10,2)").alias("amount"),
                F.element_at(statuses, (F.col("id") % 5 + 1).cast("int")).alias("status"),
                F.current_timestamp().alias("updated_at"),
            )
            .writeTo(TABLE)
            .append()
        )


def time_query(spark: SparkSession, warmup: int, runs: int) -> tuple[float, list[float]]:
    for _ in range(warmup):
        spark.sql(QUERY).collect()
    timings = []
    for _ in range(runs):
        t0 = time.perf_counter()
        spark.sql(QUERY).collect()
        timings.append((time.perf_counter() - t0) * 1000)
    return statistics.median(timings), timings


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--rows", type=int, default=2_000_000)
    parser.add_argument("--commits", type=int, default=100)
    parser.add_argument("--files-per-commit", type=int, default=8)
    parser.add_argument("--warmup", type=int, default=3)
    parser.add_argument("--runs", type=int, default=15)
    args = parser.parse_args()

    spark = get_spark("compaction-benchmark")

    t0 = time.perf_counter()
    build_small_files(spark, args.rows, args.commits, args.files_per_commit)
    print(f"built {TABLE} in {time.perf_counter() - t0:.1f}s")

    files_before = data_file_count(spark, TABLE)
    median_before, runs_before = time_query(spark, args.warmup, args.runs)
    print(f"before: {files_before} files, median {median_before:.0f} ms")

    t0 = time.perf_counter()
    rewrite = compact(spark, TABLE)
    compaction_s = time.perf_counter() - t0
    print(f"compaction took {compaction_s:.1f}s: {rewrite}")

    files_after = data_file_count(spark, TABLE)
    median_after, runs_after = time_query(spark, args.warmup, args.runs)
    print(f"after:  {files_after} files, median {median_after:.0f} ms")

    results = {
        "rows": args.rows,
        "commits": args.commits,
        "files_per_commit": args.files_per_commit,
        "runs": args.runs,
        "files_before": files_before,
        "files_after": files_after,
        "median_ms_before": round(median_before, 1),
        "median_ms_after": round(median_after, 1),
        "speedup": round(median_before / median_after, 2),
        "compaction_seconds": round(compaction_s, 1),
        "timings_ms_before": [round(t, 1) for t in runs_before],
        "timings_ms_after": [round(t, 1) for t in runs_after],
    }
    out = Path(__file__).with_name("results.json")
    out.write_text(json.dumps(results, indent=2) + "\n")

    print("\n| | Data files | Median query latency |")
    print("|---|---:|---:|")
    print(f"| Before compaction | {files_before} | {median_before:.0f} ms |")
    print(f"| After compaction | {files_after} | {median_after:.0f} ms |")
    print(f"\nspeedup {results['speedup']}x over {args.runs} runs; written to {out}")


if __name__ == "__main__":
    main()
