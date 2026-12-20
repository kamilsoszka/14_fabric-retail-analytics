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

RUN_ID = str(uuid.uuid4())
NOW = datetime.now(timezone.utc)

# gold table -> (silver source, key column)
DIM_MAP = {
    "gold_dim_store": ("silver_stores", "store_id"),
    "gold_dim_product": ("silver_products", "product_id"),
    "gold_dim_promotion": ("silver_promotions", "promo_id"),
    "gold_dim_customer": ("silver_customers", "customer_id"),
    "gold_dim_date": ("silver_dates", "date_key"),
}

NO_PROMO_ID = 0  # sales.promo_id value that means "sale without a promotion"
log_rows = []


def require_unique_key(df, key_col, table):
    total = df.count()
    distinct = df.select(key_col).distinct().count()
    if total != distinct:
        raise ValueError(f"{table} grain violation: {total} rows, {distinct} distinct {key_col}")
    return total

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# dimensions: the key must be unique before the table is published to the semantic model
for gold, (silver, key_col) in DIM_MAP.items():
    df = spark.table(silver).withColumn("_gold_built_at_utc", F.lit(NOW).cast("timestamp"))
    n = require_unique_key(df, key_col, gold)
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(gold)
    log_rows.append((gold, n, silver, RUN_ID, "gold"))
    print(f"{gold}: {n} rows, key {key_col} unique")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# fact: one row per sales_id
fact = (
    spark.table("silver_sales")
    .withColumn("is_return_flag", F.col("is_return").cast("boolean"))
    .withColumn("has_promo", (F.col("promo_id") != NO_PROMO_ID).cast("boolean"))
    .withColumn("net_amount_abs", F.abs(F.col("net_amount")))
    .withColumn("_gold_built_at_utc", F.lit(NOW).cast("timestamp"))
)
total = require_unique_key(fact, "sales_id", "gold_fact_sales")
fact.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold_fact_sales")
log_rows.append(("gold_fact_sales", total, "silver_sales", RUN_ID, "gold"))
print(f"gold_fact_sales: {total} rows, grain OK")

log_df = spark.createDataFrame(
    log_rows,
    schema="table_name STRING, row_count BIGINT, source_path STRING, run_id STRING, layer STRING",
)
log_df = log_df.withColumn("recorded_at_utc", F.lit(NOW).cast("timestamp"))
log_df.write.format("delta").mode("append").saveAsTable("etl_run_log")
print("etl_run_log updated (gold)")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
