"""Batch upsert from the raw table into the orders table, using write-audit-publish.

1. Read raw events added since the last processed raw snapshot (incremental read).
2. Drop rows without an order_id (unparseable or missing key) and keep the
   latest event per order, which also removes duplicate deliveries.
3. WRITE:   MERGE INTO the orders table on a new branch `audit_<id>`.
4. AUDIT:   run the quality checks against that branch.
5. PUBLISH: fast-forward `main` to the branch only if every check passed.
   A failed batch stays on its branch for inspection and never reaches `main`.

    python -m pipeline.upsert
"""

from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from pipeline import config
from pipeline.quality import run_checks
from pipeline.spark import get_spark
from pipeline.tables import ensure_tables

CHECKPOINT_PROPERTY = "pipeline.last-raw-snapshot-id"


def current_snapshot_id(spark: SparkSession, table: str) -> int | None:
    row = spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name = 'main'").first()
    return row.snapshot_id if row else None


def table_property(spark: SparkSession, table: str, key: str) -> str | None:
    rows = spark.sql(f"SHOW TBLPROPERTIES {table}").where(F.col("key") == key).collect()
    return rows[0].value if rows else None


def read_new_raw(spark: SparkSession, start: int | None, end: int) -> DataFrame:
    reader = spark.read.format("iceberg")
    if start is None:  # first run: everything up to `end`
        reader = reader.option("snapshot-id", str(end))
    else:  # appends after `start` (exclusive) up to `end`
        reader = reader.option("start-snapshot-id", str(start)).option("end-snapshot-id", str(end))
    return reader.load(config.RAW_TABLE)


def latest_per_order(raw: DataFrame) -> DataFrame:
    w = Window.partitionBy("order_id").orderBy(
        F.col("event_time").desc_nulls_last(),
        F.col("kafka_partition").desc(),
        F.col("kafka_offset").desc(),
    )
    return (
        raw.where(F.col("order_id").isNotNull())
        .withColumn("rn", F.row_number().over(w))
        .where("rn = 1")
        .drop("rn")
    )


MERGE_SQL = f"""
    MERGE INTO {config.ORDERS_TABLE} t
    USING batch_updates s
    ON t.order_id = s.order_id
    WHEN MATCHED AND s.event_time >= t.updated_at THEN UPDATE SET
        t.customer_id   = s.customer_id,
        t.amount        = s.amount,
        t.currency      = s.currency,
        t.status        = s.status,
        t.updated_at    = s.event_time,
        t.last_event_id = s.event_id
    WHEN NOT MATCHED THEN INSERT
        (order_id, customer_id, amount, currency, status, updated_at, last_event_id)
        VALUES (s.order_id, s.customer_id, s.amount, s.currency, s.status, s.event_time, s.event_id)
"""


def run(spark: SparkSession) -> bool:
    ensure_tables(spark)
    table = config.ORDERS_TABLE

    end = current_snapshot_id(spark, config.RAW_TABLE)
    last = table_property(spark, table, CHECKPOINT_PROPERTY)
    start = int(last) if last else None
    if end is None or end == start:
        print("no new raw data")
        return True

    raw = read_new_raw(spark, start, end).cache()
    batch = latest_per_order(raw).cache()
    raw_rows, batch_rows = raw.count(), batch.count()
    dropped = raw.where(F.col("order_id").isNull()).count()
    print(f"raw rows: {raw_rows}, dropped without key: {dropped}, "
          f"duplicates/superseded: {raw_rows - dropped - batch_rows}, to merge: {batch_rows}")
    batch.createOrReplaceTempView("batch_updates")

    # WRITE to an isolated branch.
    branch = "audit_" + datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    spark.sql(f"ALTER TABLE {table} CREATE BRANCH {branch}")
    spark.conf.set("spark.wap.branch", branch)
    try:
        spark.sql(MERGE_SQL)
    finally:
        spark.conf.unset("spark.wap.branch")

    # AUDIT
    results = run_checks(spark, table, branch)
    for r in results:
        print(f"  check {r.name:<22} violations={r.violations:<6} {'PASS' if r.passed else 'FAIL'}")
    passed = all(r.passed for r in results)

    # PUBLISH (or keep the batch off main)
    if passed:
        ident = table.split(".", 1)[1]  # procedures take the name without the catalog
        spark.sql(f"CALL {config.CATALOG}.system.fast_forward('{ident}', 'main', '{branch}')")
        spark.sql(f"ALTER TABLE {table} DROP BRANCH {branch}")
        print(f"published: main fast-forwarded to {branch}")
    else:
        print(f"BLOCKED: checks failed, main unchanged; batch kept on branch '{branch}'")

    # Advance the checkpoint either way so later batches are not held back by a bad one.
    spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('{CHECKPOINT_PROPERTY}' = '{end}')")
    raw.unpersist()
    batch.unpersist()
    return passed


def main() -> None:
    spark = get_spark("orders-upsert")
    passed = run(spark)
    print(f"{config.ORDERS_TABLE} rows on main: {spark.table(config.ORDERS_TABLE).count()}")
    raise SystemExit(0 if passed else 1)


if __name__ == "__main__":
    main()
