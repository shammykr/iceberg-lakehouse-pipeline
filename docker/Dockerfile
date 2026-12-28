FROM python:3.11-slim-bookworm

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

# Spark 3.5 (Scala 2.12) + Iceberg 1.10: Iceberg publishes a runtime jar built for Spark 3.5.
ARG SPARK_VERSION=3.5.7
ARG ICEBERG_VERSION=1.10.1
ENV SPARK_PACKAGES=org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:${ICEBERG_VERSION},org.apache.iceberg:iceberg-aws-bundle:${ICEBERG_VERSION},org.apache.spark:spark-sql-kafka-0-10_2.12:${SPARK_VERSION}

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Resolve the Iceberg / Kafka jars once at build time so jobs start without network fetches.
RUN python -c "from pyspark.sql import SparkSession; \
SparkSession.builder.master('local[1]').config('spark.jars.packages', '${SPARK_PACKAGES}').getOrCreate().stop()"

WORKDIR /app
ENV PYTHONPATH=/app PYTHONUNBUFFERED=1
CMD ["sleep", "infinity"]
