"""Demo: schema evolution and time travel on an Iceberg table.

Works on a scratch copy of the orders table (lake.db.orders_demo) so the
pipeline's own table is left alone. Run after at least one upsert:

    python demo/schema_evolution_time_travel.py
"""

from pipeline import config
from pipeline.spark import get_spark

DEMO_TABLE = f"{config.NAMESPACE}.orders_demo"


def latest_snapshot(spark) -> int:
    return spark.sql(
        f"SELECT snapshot_id FROM {DEMO_TABLE}.snapshots ORDER BY committed_at DESC LIMIT 1"
    ).first().snapshot_id


def main() -> None:
    spark = get_spark("schema-evolution-time-travel-demo")

    print(f"\n== 1. Copy {config.ORDERS_TABLE} into {DEMO_TABLE}")
    spark.sql(f"DROP TABLE IF EXISTS {DEMO_TABLE} PURGE")
    spark.sql(f"CREATE TABLE {DEMO_TABLE} USING iceberg AS SELECT * FROM {config.ORDERS_TABLE}")
    v1 = latest_snapshot(spark)
    print(f"snapshot v1 = {v1}, rows = {spark.table(DEMO_TABLE).count()}")

    print("\n== 2. Schema evolution: ADD COLUMN channel (metadata-only, no data rewrite)")
    spark.sql(f"ALTER TABLE {DEMO_TABLE} ADD COLUMN channel STRING COMMENT 'sales channel'")
    spark.sql(f"""
        INSERT INTO {DEMO_TABLE}
        (order_id, customer_id, amount, currency, status, updated_at, last_event_id, channel)
        VALUES
            ('ORD-DEMO-1', 'CUST-00001', 42.50, 'USD', 'created', current_timestamp(), 'demo-1', 'web'),
            ('ORD-DEMO-2', 'CUST-00002', 99.99, 'EUR', 'paid',    current_timestamp(), 'demo-2', 'mobile')
    """)
    v2 = latest_snapshot(spark)
    print(f"snapshot v2 = {v2}")
    spark.table(DEMO_TABLE).printSchema()
    print("rows by channel (old rows read the new column as NULL):")
    spark.sql(f"SELECT channel, count(*) AS rows FROM {DEMO_TABLE} GROUP BY channel ORDER BY channel").show()

    print("== 3. Time travel")
    print(f"current: {spark.table(DEMO_TABLE).count()} rows")
    old = spark.sql(f"SELECT * FROM {DEMO_TABLE} VERSION AS OF {v1}")
    print(f"VERSION AS OF {v1}: {old.count()} rows, columns = {old.columns}")
    committed_v1 = spark.sql(
        f"SELECT committed_at FROM {DEMO_TABLE}.snapshots WHERE snapshot_id = {v1}"
    ).first().committed_at
    ts_count = spark.sql(
        f"SELECT count(*) AS n FROM {DEMO_TABLE} TIMESTAMP AS OF '{committed_v1}'"
    ).first().n
    print(f"TIMESTAMP AS OF '{committed_v1}': {ts_count} rows")
    demo_rows_v1 = spark.sql(
        f"SELECT count(*) AS n FROM {DEMO_TABLE} VERSION AS OF {v1} WHERE order_id LIKE 'ORD-DEMO%'"
    ).first().n
    print(f"rows inserted after v1 that are visible at v1: {demo_rows_v1}")

    print("\nsnapshot history:")
    spark.sql(f"SELECT snapshot_id, committed_at, operation FROM {DEMO_TABLE}.snapshots ORDER BY committed_at").show(truncate=False)


if __name__ == "__main__":
    main()
