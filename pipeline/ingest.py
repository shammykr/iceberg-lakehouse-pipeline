"""Spark Structured Streaming job: Kafka topic -> raw Iceberg table on MinIO.

Every record is landed, including malformed ones (their parsed columns are
null and the original text is kept in `payload`). Cleaning happens later, in
the upsert step.

    python -m pipeline.ingest                 # run continuously
    python -m pipeline.ingest --available-now # drain what is in Kafka, then stop
"""

import argparse
import os

from pyspark.sql import functions as F

from pipeline import config
from pipeline.spark import get_spark
from pipeline.tables import EVENT_SCHEMA, ensure_tables


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--available-now", action="store_true",
                        help="process all available records and exit")
    parser.add_argument("--trigger-seconds", type=int, default=10)
    args = parser.parse_args()

    spark = get_spark("orders-ingest")
    ensure_tables(spark)

    kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP)
        .option("subscribe", config.KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    payload = F.col("value").cast("string")
    events = (
        kafka.select(
            F.from_json(payload, EVENT_SCHEMA).alias("e"),
            payload.alias("payload"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
        )
        .select("e.*", "payload", "kafka_partition", "kafka_offset")
        .withColumn("ingested_at", F.current_timestamp())
    )

    writer = (
        events.writeStream.format("iceberg")
        .outputMode("append")
        .option("checkpointLocation", os.path.join(config.CHECKPOINT_DIR, "orders_raw"))
        .option("fanout-enabled", "true")
    )
    writer = (writer.trigger(availableNow=True) if args.available_now
              else writer.trigger(processingTime=f"{args.trigger_seconds} seconds"))

    query = writer.toTable(config.RAW_TABLE)
    query.awaitTermination()

    count = spark.table(config.RAW_TABLE).count()
    print(f"{config.RAW_TABLE} now holds {count} rows")


if __name__ == "__main__":
    main()
