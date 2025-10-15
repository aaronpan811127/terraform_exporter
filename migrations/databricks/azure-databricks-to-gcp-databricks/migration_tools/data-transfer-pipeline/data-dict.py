# Databricks notebook source
# MAGIC %run ./00-config

# COMMAND ----------

# deepclone_staging_status_database
# Contains checkpoint for each deep clone job referent to the convertion from managed database to external table.

spark.read.load(gcp_deepclone_staging_status_database).limit(10).display()

# COMMAND ----------

# gcp_create_tables_sql_history
# List if a table was imported to UC
spark.read.load(gcp_create_tables_sql_history).limit(10).display()

# COMMAND ----------

# gcp_sts_job_create_status
# list the status of each Storage Transfer Service configuration.
# It does not contains the status of each data transfer.

spark.read.load(gcp_sts_job_create_status).limit(10).display()


# COMMAND ----------

# gcp_checkpoint_migration_database
# - list tables considered for the migration (column "shoudl_be_imported == yes" in the excel file)
# - list tables with valid storage (does_location_exists == true). Tables with "does_location_exists == false" will not be processed.

spark.read.load(gcp_checkpoint_migration_database).limit(10).display()
