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
from pyspark.sql.types import DoubleType, IntegerType, LongType, ShortType, StringType, StructField, StructType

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

# source file, explicit schema (None = inferred), key columns that must exist and be integers
TABLES = {
    "stores": ("stores.csv", None, ["store_id"]),
    "products": ("products.csv", None, ["product_id"]),
    "promotions": ("promotions.csv", None, ["promo_id"]),
    "customers": ("customers.csv", None, ["customer_id"]),
    "dates": ("dates.csv", None, ["date_key"]),
    "sales": ("sales.csv", SALES_SCHEMA, ["sales_id"]),
}

INTEGER_TYPES = (ShortType, IntegerType, LongType)


def check_key_contract(df, table, key_cols):
    """Fail fast when a key column is missing or was inferred as a non-integer type."""
    fields = {f.name: f.dataType for f in df.schema.fields}
    for col in key_cols:
        if col not in fields:
            raise ValueError(f"{table}: key column '{col}' is missing in the source file")
        if not isinstance(fields[col], INTEGER_TYPES):
            raise ValueError(f"{table}: key column '{col}' must be an integer but was read as {fields[col].simpleString()}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

ingest_summary = []

for name, (fname, schema, key_cols) in TABLES.items():
    path = f"{RAW_DIR}/{fname}"
    reader = spark.read.option("header", "true").option("mode", "PERMISSIVE")
    if schema is not None:
        df = reader.schema(schema).csv(path)
    else:
        df = reader.option("inferSchema", "true").csv(path)

    check_key_contract(df, name, key_cols)

    df = df.withColumn("_ingested_at_utc", F.lit(NOW).cast("timestamp"))
    df = df.withColumn("_ingestion_run_id", F.lit(RUN_ID))

    target = f"bronze_{name}"
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(target)

    n = spark.table(target).count()  # count the written table, not the CSV scan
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

# append creates the table on the first run; real errors (e.g. schema drift) must not be swallowed
log_df.write.format("delta").mode("append").saveAsTable("etl_run_log")
print("etl_run_log updated (bronze)")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
