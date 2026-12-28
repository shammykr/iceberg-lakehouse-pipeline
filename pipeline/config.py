"""Runtime settings, read from the environment set in docker-compose.yml."""

import os

CATALOG = "lake"
NAMESPACE = f"{CATALOG}.db"
RAW_TABLE = f"{NAMESPACE}.orders_raw"
ORDERS_TABLE = f"{NAMESPACE}.orders"

CATALOG_URI = os.environ.get("CATALOG_URI", "http://localhost:8181")
S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://localhost:9000")
WAREHOUSE = os.environ.get("WAREHOUSE", "s3://warehouse/")

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "orders")

CHECKPOINT_DIR = os.environ.get("CHECKPOINT_DIR", "/tmp/checkpoints")
SPARK_PACKAGES = os.environ.get("SPARK_PACKAGES", "")

# Quality gate thresholds.
MAX_ORDER_AMOUNT = 10_000
