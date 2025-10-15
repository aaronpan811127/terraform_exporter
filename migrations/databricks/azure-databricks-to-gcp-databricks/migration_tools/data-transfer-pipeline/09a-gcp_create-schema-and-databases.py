# Databricks notebook source
# To review

# COMMAND ----------

pip install openpyxl fsspec

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

#Imports
import pandas as pd
import pyspark.sql.functions as F


# COMMAND ----------

# MAGIC %md
# MAGIC ## Config

# COMMAND ----------

# MAGIC %run ./00-config

# COMMAND ----------

# load Checkpoint database
df_tables = spark.read.format("delta").load(gcp_checkpoint_migration_database)

# COMMAND ----------

# create schema
df_sql = (
    df_tables
    .select("database")
    .distinct()
    .withColumn("create_table_sql", F.concat(F.lit(f"create schema if not exists `{target_ws_name}`."),"database", F.lit(";") ))
    .withColumn("order", F.lit(1))
    .select("order","create_table_sql")

 )

# COMMAND ----------

# create table sql
df_sql = (
    df_tables
    .select("database", "name", "transfer_target_paramenter", "table_format")
    .distinct()
    .withColumn("create_table_sql", F.concat(F.lit(f"create table if not exists `{target_ws_name}`."),"database", F.lit("."),"name",  F.lit(" using "), "table_format", F.lit(" location '"), "transfer_target_paramenter", F.lit("';")))
    .withColumn("order", F.lit(2))
    .select("order","create_table_sql")

 ).union(df_sql)

# COMMAND ----------

df_sql.write.format("delta").mode("overwrite").option("mergeSchema", "true").save(gcp_create_table_sql)
