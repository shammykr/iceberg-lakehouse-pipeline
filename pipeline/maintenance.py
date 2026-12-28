"""Table maintenance: compact small data files, then expire old snapshots.

    python -m pipeline.maintenance                       # lake.db.orders
    python -m pipeline.maintenance --table lake.db.orders_raw --retain-last 20

Note: the upsert job reads the raw table incrementally from its last processed
snapshot, so keep enough raw snapshots (--retain-last / --max-age-hours) that
the checkpoint is not expired before the next upsert run.
"""

import argparse
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession

from pipeline import config
from pipeline.spark import get_spark


def _split(table: str) -> tuple[str, str]:
    catalog, ident = table.split(".", 1)
    return catalog, ident


def data_file_count(spark: SparkSession, table: str) -> int:
    return spark.sql(f"SELECT count(*) AS n FROM {table}.files").first().n


def snapshot_count(spark: SparkSession, table: str) -> int:
    return spark.sql(f"SELECT count(*) AS n FROM {table}.snapshots").first().n


def compact(spark: SparkSession, table: str, target_file_mb: int = 128) -> dict:
    catalog, ident = _split(table)
    row = spark.sql(f"""
        CALL {catalog}.system.rewrite_data_files(
            table => '{ident}',
            options => map(
                'min-input-files', '2',
                'target-file-size-bytes', '{target_file_mb * 1024 * 1024}'
            )
        )
    """).first()
    return row.asDict()


def expire_snapshots(spark: SparkSession, table: str, max_age_hours: float, retain_last: int) -> dict:
    catalog, ident = _split(table)
    older_than = (datetime.now(timezone.utc) - timedelta(hours=max_age_hours)).strftime("%Y-%m-%d %H:%M:%S")
    row = spark.sql(f"""
        CALL {catalog}.system.expire_snapshots(
            table => '{ident}',
            older_than => TIMESTAMP '{older_than}',
            retain_last => {retain_last}
        )
    """).first()
    return row.asDict()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--table", default=config.ORDERS_TABLE)
    parser.add_argument("--target-file-mb", type=int, default=128)
    parser.add_argument("--max-age-hours", type=float, default=24.0,
                        help="expire snapshots older than this")
    parser.add_argument("--retain-last", type=int, default=5,
                        help="always keep at least this many snapshots")
    args = parser.parse_args()

    spark = get_spark("table-maintenance")
    print(f"{args.table}: {data_file_count(spark, args.table)} data files, {snapshot_count(spark, args.table)} snapshots")
    print("rewrite_data_files:", compact(spark, args.table, args.target_file_mb))
    print("expire_snapshots:  ", expire_snapshots(spark, args.table, args.max_age_hours, args.retain_last))
    print(f"{args.table}: {data_file_count(spark, args.table)} data files, {snapshot_count(spark, args.table)} snapshots")


if __name__ == "__main__":
    main()
