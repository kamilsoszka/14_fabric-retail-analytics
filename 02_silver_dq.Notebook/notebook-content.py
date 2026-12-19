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

from pyspark.sql import Window
from pyspark.sql import functions as F

RUN_ID = str(uuid.uuid4())
NOW = datetime.now(timezone.utc)

QUARANTINE_SCHEMA = "layer STRING, source_table STRING, rule STRING, run_id STRING, recorded_at_utc TIMESTAMP, row_json STRING"

TABLE_KEYS = {
    "stores": ["store_id"],
    "products": ["product_id"],
    "promotions": ["promo_id"],
    "customers": ["customer_id"],
    "dates": ["date_key"],
    "sales": ["sales_id"],
}

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def _ensure_quarantine():
    if not spark.catalog.tableExists("dq_quarantine"):
        empty = spark.createDataFrame([], schema=QUARANTINE_SCHEMA)
        empty.write.format("delta").mode("overwrite").saveAsTable("dq_quarantine")


def _quarantine(df, source_table, rule):
    payload = F.to_json(F.struct(*[F.col(c).alias(c) for c in df.columns]))
    out = df.select(
        F.lit("silver").alias("layer"),
        F.lit(source_table).alias("source_table"),
        F.lit(rule).alias("rule"),
        F.lit(RUN_ID).alias("run_id"),
        F.lit(NOW).cast("timestamp").alias("recorded_at_utc"),
        payload.alias("row_json"),
    )
    out.write.format("delta").mode("append").saveAsTable("dq_quarantine")


def _dedupe(df, pk_cols):
    w = Window.partitionBy(*pk_cols).orderBy(F.col("_ingested_at_utc").desc_nulls_last())
    ranked = df.withColumn("_rn", F.row_number().over(w))
    clean = ranked.filter(F.col("_rn") == 1).drop("_rn")
    dups = ranked.filter(F.col("_rn") > 1).drop("_rn")
    return clean, dups


def _null_pk(df, pk_cols):
    cond = None
    for c in pk_cols:
        x = F.col(c).isNull()
        cond = x if cond is None else (cond | x)
    return df.filter(cond)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

_ensure_quarantine()
silver_summary = []
for table, keys in TABLE_KEYS.items():
    df = spark.table(f"bronze_{table}")
    nulls = _null_pk(df, keys)
    n_nulls = nulls.count()
    if n_nulls > 0:
        _quarantine(nulls, f"bronze_{table}", "null_pk")
        df = df.subtract(nulls)
    clean, dups = _dedupe(df, keys)
    n_dups = dups.count()
    if n_dups > 0:
        _quarantine(dups, f"bronze_{table}", "duplicate_pk")
    target = f"silver_{table}"
    clean.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(target)
    n = clean.count()
    silver_summary.append((target, n))
    print(f"{target}: {n} rows (null_pk={n_nulls}, dup_pk={n_dups})")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

fact = spark.table("silver_sales")
fk_dimensions = {
    "date_key": "silver_dates",
    "product_id": "silver_products",
    "customer_id": "silver_customers",
    "store_id": "silver_stores",
    "promo_id": "silver_promotions",
}
for fk_col, dim_table in fk_dimensions.items():
    dim = spark.table(dim_table).select(F.col(fk_col).alias("_k")).distinct()
    bad = fact.join(dim, fact[fk_col] == dim["_k"], "left_anti")
    n_bad = bad.count()
    if n_bad > 0:
        _quarantine(bad, "silver_sales", f"fk_{fk_col}_missing")
        fact = fact.join(dim, fact[fk_col] == dim["_k"], "left_semi")
fact.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver_sales")
print(f"silver_sales after FK checks: {fact.count()} rows")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

log_rows = [(t, n, f"silver_{t}", RUN_ID, "silver") for (t, n) in silver_summary]
log_df = spark.createDataFrame(
    log_rows,
    schema="table_name STRING, row_count BIGINT, source_path STRING, run_id STRING, layer STRING",
)
log_df = log_df.withColumn("recorded_at_utc", F.lit(NOW).cast("timestamp"))
log_df.write.format("delta").mode("append").saveAsTable("etl_run_log")
print("etl_run_log updated (silver)")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
