"""Data quality checks run against an audit branch before it is published."""

from dataclasses import dataclass

from pyspark.sql import SparkSession

from pipeline import config

REQUIRED_COLUMNS = ["order_id", "customer_id", "amount", "currency", "status", "updated_at"]


@dataclass
class CheckResult:
    name: str
    violations: int

    @property
    def passed(self) -> bool:
        return self.violations == 0


def run_checks(spark: SparkSession, table: str, branch: str) -> list[CheckResult]:
    """Count violations of each rule on `table` as of `branch`."""
    null_expr = " OR ".join(f"{c} IS NULL" for c in REQUIRED_COLUMNS)
    row = spark.sql(f"""
        SELECT
            count_if({null_expr})                               AS null_required,
            count(*) - count(DISTINCT order_id)                 AS duplicate_keys,
            count_if(amount < 0 OR amount > {config.MAX_ORDER_AMOUNT}) AS amount_out_of_range
        FROM {table} VERSION AS OF '{branch}'
    """).first()
    return [CheckResult(name, int(row[name] or 0)) for name in row.asDict()]
