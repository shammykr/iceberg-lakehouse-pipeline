"""Table definitions for the raw landing table and the query-ready orders table."""

from pyspark.sql import SparkSession
from pyspark.sql.types import DecimalType, StringType, StructField, StructType, TimestampType

from pipeline import config

# Shape of an order event as produced to Kafka (JSON).
EVENT_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("order_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("amount", DecimalType(10, 2)),
    StructField("currency", StringType()),
    StructField("status", StringType()),
    StructField("event_time", TimestampType()),
])


def ensure_tables(spark: SparkSession) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {config.NAMESPACE}")

    # Append-only landing zone: every Kafka record, valid or not, plus where it came from.
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {config.RAW_TABLE} (
            event_id        STRING,
            order_id        STRING,
            customer_id     STRING,
            amount          DECIMAL(10, 2),
            currency        STRING,
            status          STRING,
            event_time      TIMESTAMP,
            payload         STRING,
            kafka_partition INT,
            kafka_offset    BIGINT,
            ingested_at     TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (days(ingested_at))
        TBLPROPERTIES ('format-version' = '2')
    """)

    # Query-ready table: one row per order, latest state wins.
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {config.ORDERS_TABLE} (
            order_id      STRING,
            customer_id   STRING,
            amount        DECIMAL(10, 2),
            currency      STRING,
            status        STRING,
            updated_at    TIMESTAMP,
            last_event_id STRING
        )
        USING iceberg
        TBLPROPERTIES (
            'format-version' = '2',
            'write.wap.enabled' = 'true'
        )
    """)
