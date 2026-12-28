"""SparkSession wired to the Iceberg REST catalog and MinIO."""

from pyspark.sql import SparkSession

from pipeline import config


def get_spark(app_name: str) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(f"spark.sql.catalog.{config.CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{config.CATALOG}.type", "rest")
        .config(f"spark.sql.catalog.{config.CATALOG}.uri", config.CATALOG_URI)
        .config(f"spark.sql.catalog.{config.CATALOG}.warehouse", config.WAREHOUSE)
        .config(f"spark.sql.catalog.{config.CATALOG}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config(f"spark.sql.catalog.{config.CATALOG}.s3.endpoint", config.S3_ENDPOINT)
        .config(f"spark.sql.catalog.{config.CATALOG}.s3.path-style-access", "true")
    )
    if config.SPARK_PACKAGES:
        builder = builder.config("spark.jars.packages", config.SPARK_PACKAGES)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
