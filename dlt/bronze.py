import dlt
from pyspark.sql.functions import *

# Configure raw path in DLT pipeline settings
RAW_PATH = spark.conf.get("raw_path", "/mnt/raw/banking")

@dlt.table(
    name="bronze_customers",
    comment="Raw ingested customers from CSV"
)
@dlt.expect_or_drop("valid_customer_id", "customer_id IS NOT NULL")
def bronze_customers():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .load(f"{RAW_PATH}/customers.csv")
    )

@dlt.table(
    name="bronze_transactions",
    comment="Raw ingested transactions from CSV"
)
@dlt.expect_or_drop("valid_transaction_id", "transaction_id IS NOT NULL")
def bronze_transactions():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .load(f"{RAW_PATH}/transactions.csv")
    )
