"""sales_rollup — daily aggregation over regional sales.

Known bug (left in place for demo purposes): a single hot region accounts
for ~70% of sales, so the groupBy below produces a heavily skewed shuffle
that pushes one executor far past its memory budget. The dim table is
small enough to broadcast but the code does not hint that, so Spark picks
a sort-merge join.
"""

from pyspark.sql import SparkSession, functions as F


def rollup(spark: SparkSession) -> None:
    # Enable Adaptive Query Execution with skew join optimization
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")

    sales = spark.read.parquet("s3://prod-events/sales/2026-05-31/")
    customers = spark.table("warehouse.customers")

    # BUG: no broadcast on the small dim, no salt on the hot region key.
    joined = sales.join(customers, on="customer_id", how="left")

    result = (
        joined.groupBy("region", "customer_id")
        .agg(
            F.sum("amount").alias("total_amount"),
            F.count("order_id").alias("order_count"),
        )
    )

    (
        result.write.format("delta")
        .mode("overwrite")
        .saveAsTable("warehouse.regional_sales_daily")
    )


if __name__ == "__main__":
    spark = SparkSession.builder.appName("sales_rollup").getOrCreate()
    rollup(spark)