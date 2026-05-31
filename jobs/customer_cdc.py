"""customer_cdc — apply daily CDC events to the customers Delta table.

Known bug (left in place for demo purposes): upstream changed the
customer_id column type from BIGINT to STRING, but the join below still
treats it as BIGINT. The job raises:

  java.lang.ClassCastException: java.lang.String cannot be cast to
  java.lang.Long at column customer_id
"""

from pyspark.sql import SparkSession, functions as F


def apply_cdc(spark: SparkSession) -> None:
    events = spark.read.json("s3://prod-events/customer_cdc/2026-05-30/")
    customers = spark.table("warehouse.customers")

    # FIX: Cast customer_id from String to Long to match the customers table schema
    events = events.withColumn("customer_id", F.col("customer_id").cast("long"))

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
