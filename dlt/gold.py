import dlt
from pyspark.sql.functions import col, to_date, count, sum as fsum

@dlt.table(
    name="gold_daily_txn_metrics",
    comment="Business-level daily transaction metrics"
)
def gold_daily_txn_metrics():
    return (
        dlt.read("silver_transactions")
        .withColumn("txn_date", to_date(col("txn_ts")))
        .groupBy("txn_date", "currency", "txn_type")
        .agg(
            count("*").alias("txn_count"),
            fsum(col("amount")).alias("total_amount")
        )
    )
