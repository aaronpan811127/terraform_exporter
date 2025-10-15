# Databricks notebook source
# Define your storage account details and SAS token
storage_account_name = "stgdataengggov"
container_name = "databricks-migration"
sas_token = dbutils.secrets.get(scope = "databricks-migration-scope", key = "databricks-migration-container-rw")
#sas_token = "?" + sas_token

# Define the source URL for the storage container
source_url = f"wasbs://{container_name}@{storage_account_name}.blob.core.windows.net/"

# Define the mount point path in DBFS
mount_point = "/mnt/databricks-migration"

# Define the extra configurations using the SAS token
extra_configs = {f"fs.azure.sas.{container_name}.{storage_account_name}.blob.core.windows.net": sas_token}

# Mount the storage container
dbutils.fs.mount(
  source = source_url,
  mount_point = mount_point,
  extra_configs = extra_configs
)

# COMMAND ----------

#dbutils.fs.unmount("/mnt/databricks-migration")
