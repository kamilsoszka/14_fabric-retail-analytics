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
from functools import reduce

from pyspark.sql import Window
from pyspark.sql import functions as F

RUN_ID = str(uuid.uuid4())
NOW = datetime.now(timezone.utc)

QUARANTINE_SCHEMA = "layer STRING, source_table STRING, rule STRING, run_id STRING, recorded_at_utc TIMESTAMP, row_json STRING"
METADATA_COLS = ["_ingested_at_utc", "_ingestion_run_id"]

DIMENSION_KEYS = {
    "stores": ["store_id"],
    "products": ["product_id"],
    "promotions": ["promo_id"],
    "customers": ["customer_id"],
    "dates": ["date_key"],
}
FACT_KEYS = {"sales": ["sales_id"]}

# sales foreign key -> silver dimension that must contain it
FK_DIMENSIONS = {
    "date_key": "silver_dates",
    "product_id": "silver_products",
    "customer_id": "silver_customers",
    "store_id": "silver_stores",
    "promo_id": "silver_promotions",
}


def ensure_quarantine():
    if not spark.catalog.tableExists("dq_quarantine"):
        empty = spark.createDataFrame([], schema=QUARANTINE_SCHEMA)
        empty.write.format("delta").mode("overwrite").saveAsTable("dq_quarantine")


def quarantine(df, source_table, rule):
    """Append rejected rows (serialized as JSON) with the rule that rejected them."""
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


def split_null_keys(df, key_cols):
    """Return (valid, rejected). NULL in any key column rejects the row; no other row is touched."""
    has_null_key = reduce(lambda a, b: a | b, [F.col(c).isNull() for c in key_cols])
    return df.filter(~has_null_key), df.filter(has_null_key)


def dedupe(df, key_cols):
    """Keep one row per key: newest ingestion first, ties broken by a hash of the row (deterministic)."""
    data_cols = [c for c in df.columns if c not in METADATA_COLS]
    order = [F.col("_ingested_at_utc").desc_nulls_last(), F.xxhash64(*[F.col(c) for c in data_cols]).asc()]
    ranked = df.withColumn("_rn", F.row_number().over(Window.partitionBy(*key_cols).orderBy(*order)))
    return ranked.filter("_rn = 1").drop("_rn"), ranked.filter("_rn > 1").drop("_rn")


def clean_table(table, key_cols):
    """Null-key check + deduplication for one bronze table. Returns (clean_df, n_null, n_dup)."""
    bronze = spark.table(f"bronze_{table}")
    valid, null_keys = split_null_keys(bronze, key_cols)
    n_null = null_keys.count()
    if n_null:
        quarantine(null_keys, f"bronze_{table}", "null_pk")
    clean, dups = dedupe(valid, key_cols)
    n_dup = dups.count()
    if n_dup:
        quarantine(dups, f"bronze_{table}", "duplicate_pk")
    return clean, n_null, n_dup

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

ensure_quarantine()
silver_summary = []

# 1) dimensions: null-key check, deduplication, write
for table, keys in DIMENSION_KEYS.items():
    clean, n_null, n_dup = clean_table(table, keys)
    target = f"silver_{table}"
    clean.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(target)
    n = spark.table(target).count()
    silver_summary.append((target, n))
    print(f"{target}: {n} rows (null_pk={n_null}, dup_pk={n_dup})")

# 2) fact: null-key check, deduplication, foreign-key validation, then a single write
fact, n_null, n_dup = clean_table("sales", FACT_KEYS["sales"])
print(f"silver_sales before FK checks: null_pk={n_null}, dup_pk={n_dup}")

for fk_col, dim_table in FK_DIMENSIONS.items():
    dim_keys = spark.table(dim_table).select(F.col(fk_col).alias("_k")).distinct()
    orphans = fact.join(dim_keys, fact[fk_col] == dim_keys["_k"], "left_anti")
    n_orphans = orphans.count()
    if n_orphans:
        quarantine(orphans, "silver_sales", f"fk_{fk_col}_missing")
        fact = fact.join(dim_keys, fact[fk_col] == dim_keys["_k"], "left_semi")
    print(f"FK {fk_col} -> {dim_table}: {n_orphans} orphan rows")

fact.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver_sales")
n_sales = spark.table("silver_sales").count()
silver_summary.append(("silver_sales", n_sales))
print(f"silver_sales (final, after all checks): {n_sales} rows")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# the log carries the FINAL post-validation row counts
log_rows = [(t, n, t.replace("silver_", "bronze_", 1), RUN_ID, "silver") for (t, n) in silver_summary]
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
