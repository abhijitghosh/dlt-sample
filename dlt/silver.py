import dlt
from pyspark.sql.functions import col, to_timestamp

@dlt.table(
    name="silver_transactions",
    comment="Cleaned and typed transactions"
)
@dlt.expect_or_fail("positive_amount", "amount > 0")
def silver_transactions():
    return dlt.read_stream("bronze_transactions").select(
        col("transaction_id"),
        col("account_id"),
        col("customer_id"),
        to_timestamp(col("txn_ts")).alias("txn_ts"),
        col("txn_type"),
        col("merchant"),
        col("amount").cast("double").alias("amount"),
        col("currency"),
        col("status").alias("txn_status"),
        col("reference")
    )
