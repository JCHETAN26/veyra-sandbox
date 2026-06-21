"""customer_cdc — apply daily CDC events to the customers Delta table.

Known bug (left in place for demo purposes): upstream changed the
customer_id column type from BIGINT to STRING, but the join below still
treats it as BIGINT. The job raises:

  java.lang.ClassCastException: java.lang.String cannot be cast to
  java.lang.Long at column customer_id
"""

from pyspark.sql import SparkSession, functions as F


def apply_cdc(spark: SparkSession) -> None:
    # Configure executor memory to prevent OOM during shuffle-heavy operations
    spark.conf.set("spark.executor.memory", "8g")
    spark.conf.set("spark.executor.memoryOverhead", "2g")

    events = spark.read.json("s3://prod-events/customer_cdc/2026-05-30/")
    customers = spark.table("warehouse.customers")

    # BUG: events.customer_id is now string but customers.customer_id is
    # still long. The implicit join cast fails on the executor.
    merged = events.join(customers, on="customer_id", how="left")

    result = (
        merged.groupBy("customer_id")
        .agg(F.max("event_ts").alias("latest_event_ts"))
    )

    (
        result.write.format("delta")
        .mode("overwrite")
        .saveAsTable("warehouse.customer_latest_events")
    )


if __name__ == "__main__":
    spark = SparkSession.builder.appName("customer_cdc").getOrCreate()
    apply_cdc(spark)
