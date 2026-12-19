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

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

DIM_MAP = {
    "gold_dim_store": "silver_stores",
    "gold_dim_product": "silver_products",
    "gold_dim_promotion": "silver_promotions",
    "gold_dim_customer": "silver_customers",
    "gold_dim_date": "silver_dates",
}
for gold, silver in DIM_MAP.items():
    df = spark.table(silver).withColumn("_gold_built_at_utc", F.lit(NOW).cast("timestamp"))
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(gold)
    print(f"{gold}: {df.count()} rows")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

fact = spark.table("silver_sales")
fact = (
    fact.withColumn("is_return_flag", F.col("is_return").cast("boolean"))
    .withColumn("has_promo", (F.col("promo_id") != 0).cast("boolean"))
    .withColumn("net_amount_abs", F.abs(F.col("net_amount")))
    .withColumn("_gold_built_at_utc", F.lit(NOW).cast("timestamp"))
)
total = fact.count()
distinct = fact.select("sales_id").distinct().count()
if total != distinct:
    raise ValueError(f"gold_fact_sales grain violation: {total} rows, {distinct} distinct sales_id")
fact.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold_fact_sales")
print(f"gold_fact_sales: {total} rows, grain OK")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

log_rows = [("gold_fact_sales", total, "silver_sales", RUN_ID, "gold")]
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
