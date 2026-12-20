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

spark.sql("""
    SELECT layer, table_name, row_count, recorded_at_utc
    FROM etl_run_log
    ORDER BY recorded_at_utc DESC
    LIMIT 20
""").show(truncate=False)

spark.sql("""
    SELECT source_table, rule, COUNT(*) AS rows
    FROM dq_quarantine
    GROUP BY source_table, rule
    ORDER BY source_table, rule
""").show(truncate=False)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
