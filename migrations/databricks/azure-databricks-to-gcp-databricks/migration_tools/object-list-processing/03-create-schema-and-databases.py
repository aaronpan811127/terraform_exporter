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

# MAGIC %sql
# MAGIC -- to review
# MAGIC select * from `prod-us-CUSTOMER-data-engg`.`databricks-migration`.checkpoint_migration_database
# MAGIC where does_location_exists is false
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Config

# COMMAND ----------

# MAGIC %run ./00-config

# COMMAND ----------

# MAGIC %md
# MAGIC ## Excel file reading and enrichment

# COMMAND ----------

def read_file(file_path, sheet_name=None):
    """Read a file based on its extension, forcing all columns to be strings."""
    if file_path.endswith(".csv"):
        return pd.read_csv(file_path, dtype=str)
    elif file_path.endswith(".xlsx") or file_path.endswith(".xls"):
        # Use the specified sheet name for Excel files, forcing all columns to be strings
        return pd.read_excel(file_path, sheet_name=sheet_name, dtype=str)
    else:
        raise ValueError("Unsupported file type. Only .csv, .xlsx, and .xls are supported.")
    

# COMMAND ----------

dfp_tmp = read_file(csv_or_excel_path, sheet_name="UCXTables")
df_tables_raw = (
    spark.createDataFrame(
        dfp_tmp[dfp_tmp["Should_be_imported"].str.lower() == "yes"]
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Explode Raw and Bronze Tables reported by Sam's Club

# COMMAND ----------


df_tables_raw = (
    df_tables_raw
    .where(F.col("Bronze_Staging_data").isNotNull())
    .withColumn("location", F.explode(F.split(F.regexp_replace(F.regexp_replace("Bronze_Staging_data", " ", ""),";$",""), ";")))
    .withColumn("Bronze_Staging_data", F.lit(None))
    .withColumn("name_tmp", F.split("location", "/"))
    .withColumn("name", F.col("name_tmp")[F.size("name_tmp") -1])
    .drop("name_tmp")
).union(df_tables_raw)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Enrich All Tables (UCX + Raw/Bronze)

# COMMAND ----------

df_tables = (
    df_tables_raw
    .withColumn("folder_table_name_tmp", F.split("location","/"))
    .withColumn("folder_table_name", F.col("folder_table_name_tmp")[F.size("folder_table_name_tmp") -1])
    .withColumn("folder_location", F.replace("location", F.lit("dbfs:"), F.lit("")))
    .withColumn("probable_mount_point", F.concat(F.lit("/"),F.col("folder_table_name_tmp")[1],F.lit("/"),F.col("folder_table_name_tmp")[2]))
    .drop("folder_table_name_tmp")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Mount Points

# COMMAND ----------

dfp_tmp = read_file(csv_or_excel_path, sheet_name="UCXMounts")
df_mounts_raw = (
    spark.createDataFrame(
        dfp_tmp[dfp_tmp["Should be imported?"].str.lower() == "yes"]
    )
)

# COMMAND ----------

df_mounts = (
    df_mounts_raw
    .withColumnRenamed("name", "mount_point").drop("Should be imported?")
    .withColumn("source_list", F.split(F.split("source","/")[2], "@"))
    .withColumn("http_source", F.concat(F.lit("https://"), F.col("source_list").getItem(1), F.lit("/"), F.col("source_list").getItem(0)))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Joining Table Data and Mount Points

# COMMAND ----------

df_tables_mounts = (
    df_tables
    .join(df_mounts, df_tables["probable_mount_point"] == df_mounts["mount_point"], "left" )
)

# COMMAND ----------

df_tables_mounts =(
    df_tables_mounts
    
    .withColumn("transfer_method", 
        F.when(
            (F.col("object_type") == "EXTERNAL")
            & 
            F.col("mount_point").isNotNull(),"sts")
        .otherwise("deepclone")
    )
    .withColumn("transfer_target_paramenter", F.concat(F.lit(target_gcp_bucket), F.lit("/"), "database", F.lit("/"), "name", F.lit("/")))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate jobs for data transfer

# COMMAND ----------

# MAGIC %md
# MAGIC ### JOBS: STS prep

# COMMAND ----------

df_transfers = (
    df_tables_mounts
    .where(F.col("transfer_method") == "sts")
    .withColumn(
        "transfer_source_paramenter", 
        F.replace(
            F.concat(
                "http_source", 
                F.replace(
                    "folder_location", 
                    "mount_point", 
                    F.lit("")
                ), 
                F.lit("/")
            ),
            F.lit(" "),
            F.lit("")
        )
    )
    .withColumn("deepclone_statement", F.lit(None))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### JOBS: Deep Clone SQL Statements

# COMMAND ----------

# deep clone tables to staging area
df_transfers = df_transfers.union(
    df_tables_mounts
    .where(F.col("transfer_method") == "deepclone")
    .withColumn("transfer_source_paramenter", 
                F.concat(
                        F.lit(deepclone_staging_url), 
                        F.lit("/"),
                        "database",
                        F.lit("/"),
                        "name", 
                        F.lit("/")
                    )
                )
    .withColumn("deepclone_statement",
                F.concat( 
                    F.lit("create or replace table delta.`"),
                    F.lit(deepclone_staging_dbfs),
                    F.lit("/"),
                    "database",
                    F.lit("/"),
                    "name",
                    F.lit("` deep clone "),
                    "database",
                    F.lit("."),
                    "name",
                    F.lit(";"),
                )
    )
    .withColumn("source_list", F.array(F.lit(container_name), F.lit(storage_account_name)))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### JOBS: STS Jobs generation

# COMMAND ----------

df_transfers = (
    df_transfers
    .withColumn("transfer_data_command", 
        F.concat(
            F.lit(gcloud_template), 
            F.lit("migration_job--"),
            "database", 
            F.lit("--"), 
            "name",
            F.lit(f"{gcp_job_sulfix} "),
            "transfer_source_paramenter",
            F.lit(" "),
            "transfer_target_paramenter",
            F.lit(" --source-creds-file="),
            F.col("source_list")[0],
            F.lit(".sas.txt --schedule-starts=2024-03-26T10:00:00-05:00 --schedule-repeats-every=24h --delete-from=destination-if-unique")
            )   
    )
)

# COMMAND ----------

# Table clean up
df_transfers = (
    df_transfers
    .drop("view_text")
    .drop("storage_properties")
    .drop("Matching_table_and_folder_name")
    .drop("Should_be_imported")
    .drop("upgraded_to")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## SQL statements

# COMMAND ----------

# create schema
# to improve!
(
    df_transfers
    .select("database")
    .distinct()
    .withColumn("sql", F.concat(F.lit("create schema if not exists `dev-us-CUSTOMER-data-engg`."),"database", F.lit(";") ))
    .select("sql")

 ).display()

# COMMAND ----------

# create table sql
(
    df_transfers
    .select("database", "name", "transfer_target_paramenter", "table_format")
    .distinct()
    .withColumn("create_table_sql", F.concat(F.lit("create table if not exists `dev-us-CUSTOMER-data-engg`."),"database", F.lit("."),"name",  F.lit(" using "), "table_format", F.lit(" location '"), "transfer_target_paramenter", F.lit("';")))

 ).write.format("delta").mode("overwrite").option("mergeSchema", "true").save(create_table_sql)
