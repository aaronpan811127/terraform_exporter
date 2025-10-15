# Databricks notebook source
pip install openpyxl

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %run ./00-config

# COMMAND ----------

import pandas as pd

# COMMAND ----------

source_ws_name
target_ws_name

# COMMAND ----------

spark.sql(f"CREATE DATABASE IF NOT EXISTS `stg-us-XYZ-data-engg`.`databricks-migration`")

# COMMAND ----------

host_name = "XYZ.azuredatabricks.net"
warehouse_id = "XYZ"
token = "XYZ"
table = "ucx_v2.tables"

# Define the connection parameters for the other workspace
other_workspace_host = host_name
other_workspace_http_path = f"/sql/1.0/warehouses/{warehouse_id}"
other_workspace_token = token
other_workspace_table = table

# Read data from the other workspace using the Databricks connector
result_df = (spark.read
    .format("databricks")
    .option("host", other_workspace_host)
    .option("httpPath", other_workspace_http_path)
    .option("personalAccessToken", other_workspace_token)
    .option("dbtable", other_workspace_table)
    .load()
)

# Display the result
result_df.display()

#Infer schema
schema = str(result_df.printSchema)
schema = (schema[schema.find('DataFrame[') + 10:-2]).replace(":", "")
print(schema)

spark.sql(f"CREATE TABLE IF NOT EXISTS `stg-us-CUSTOMER-data-engg`.`databricks-migration`.ucx_tables ({schema}) USING DELTA")

# Write the result to the table
result_df.write.mode("overwrite").format("delta").saveAsTable(f"`stg-us-CUSTOMER-data-engg`.`databricks-migration`.ucx_tables")

# COMMAND ----------

# Read data from gcp_checkpoint_migration_database location
checkpoint_df = spark.read.format("delta").load(gcp_checkpoint_migration_database)

# Display the result
checkpoint_df.display()

# Infer schema
schema = str(checkpoint_df.printSchema)
schema = (schema[schema.find('DataFrame[') + 10:-2]).replace(":", "")
print(schema)

# Create the table if it doesn't exist
spark.sql(f"CREATE TABLE IF NOT EXISTS `stg-us-CUSTOMER-data-engg`.`databricks-migration`.checkpoint_migration ({schema}) USING DELTA")

# Write the result to the table
checkpoint_df.write.mode("overwrite").format("delta").saveAsTable(f"`stg-us-CUSTOMER-data-engg`.`databricks-migration`.checkpoint_migration")

# COMMAND ----------

spark.read.load(gcp_sts_job_create_status).display()

# COMMAND ----------

# AZURE: source ws tables
#spark.sql(f"select object_type, count(object_type) as amount from {ucx_database_name}.tables group by object_type").display()

# GCP: skiped tables (does_location_exists == false)
#spark.read.format("delta").load(gcp_checkpoint_migration_database).where("does_location_exists = false").display()

# GCP: Total imported tables (does_location_exists == true)
#spark.read.format("delta").load(gcp_checkpoint_migration_database).where("does_location_exists = true").display()

# COMMAND ----------

# Spreadsheet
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


# Source objects exported by type
dfp_terraform = read_file(ws_objects_spreadsheet_full_filename, sheet_name="Terraform")
df_terraform = spark.createDataFrame(dfp_terraform)

# Source objects exported by type
df_terraform.display()

# Infer schema
schema = str(result_df.printSchema)
schema = (schema[schema.find('DataFrame[') + 10:-2]).replace(":", "")
print(schema)

spark.sql(f"CREATE TABLE IF NOT EXISTS `stg-us-CUSTOMER-data-engg`.`databricks-migration`.terraform_info ({schema}) USING DELTA")

# Write the result to the table
df_terraform.write.mode("overwrite").format("delta").saveAsTable(f"`stg-us-CUSTOMER-data-engg`.`databricks-migration`.terraform_info")

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from `stg-us-CUSTOMER-data-engg`.`databricks-migration`.checkpoint_migration

# COMMAND ----------

# Optional
# STS Jobs creation status Total, OK, Error

#SQL creation status

