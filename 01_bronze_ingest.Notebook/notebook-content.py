# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "ce6fc4bd-f164-428d-b754-5c9e2aab0ffc",
# META       "default_lakehouse_name": "lh_retail_analytics",
# META       "default_lakehouse_workspace_id": "b85d97c5-08ab-42b5-9e80-4671a289527f",
# META       "known_lakehouses": [
# META         {
# META           "id": "ce6fc4bd-f164-428d-b754-5c9e2aab0ffc"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

import uuid
from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

RUN_ID = str(uuid.uuid4())
NOW = datetime.now(timezone.utc)
RAW_DIR = "Files/raw"

SALES_SCHEMA = StructType(
    [
        StructField("sales_id", IntegerType(), False),
        StructField("date_key", IntegerType(), False),
        StructField("product_id", IntegerType(), False),
        StructField("customer_id", IntegerType(), False),
        StructField("store_id", IntegerType(), False),
        StructField("promo_id", IntegerType(), False),
        StructField("qty", IntegerType(), False),
        StructField("unit_price", DoubleType(), False),
        StructField("tax_rate", DoubleType(), False),
        StructField("net_amount", DoubleType(), False),
        StructField("payment_method", StringType(), True),
        StructField("channel", StringType(), True),
        StructField("gross_value", DoubleType(), False),
        StructField("discount_amount", DoubleType(), False),
        StructField("tax_amount", DoubleType(), False),
        StructField("ship_cost", DoubleType(), False),
        StructField("is_return", IntegerType(), False),
        StructField("ship_weight", DoubleType(), False),
        StructField("discount_applied", IntegerType(), False),
        StructField("return_reason", StringType(), True),
        StructField("delivery_days", IntegerType(), False),
        StructField("hour", IntegerType(), False),
    ]
)

TABLES = {
    "stores": ("stores.csv", None),
    "products": ("products.csv", None),
    "promotions": ("promotions.csv", None),
    "customers": ("customers.csv", None),
    "dates": ("dates.csv", None),
    "sales": ("sales.csv", SALES_SCHEMA),
}

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

ingest_summary = []
for name, (fname, schema) in TABLES.items():
    path = f"{RAW_DIR}/{fname}"
    reader = spark.read.option("header", "true").option("mode", "PERMISSIVE")
    if schema is not None:
        df = reader.schema(schema).csv(path)
    else:
        df = reader.option("inferSchema", "true").csv(path)
    df = df.withColumn("_ingested_at_utc", F.lit(NOW).cast("timestamp"))
    df = df.withColumn("_ingestion_run_id", F.lit(RUN_ID))
    target = f"bronze_{name}"
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(target)
    n = df.count()
    ingest_summary.append((target, n, path))
    print(f"{target}: {n} rows")

print(f"Bronze ingest done. run_id={RUN_ID}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

log_rows = [(t, n, p, RUN_ID, "bronze") for (t, n, p) in ingest_summary]
log_df = spark.createDataFrame(
    log_rows,
    schema="table_name STRING, row_count BIGINT, source_path STRING, run_id STRING, layer STRING",
)
log_df = log_df.withColumn("recorded_at_utc", F.lit(NOW).cast("timestamp"))
try:
    log_df.write.format("delta").mode("append").saveAsTable("etl_run_log")
except Exception:
    log_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("etl_run_log")
print("etl_run_log updated (bronze)")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
