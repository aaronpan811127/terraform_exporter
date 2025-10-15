# Databricks notebook source
# Azure configs

# Staging container config
storage_account_name = "proddataengggov"
container_name = "databricks-migration"

migration_database_base = f"/mnt/{container_name}"
checkpoint_migration_database = f"dbfs:{migration_database_base}/checkpoint_migration_database" 
csv_or_excel_path = f"/dbfs{migration_database_base}/object-list/CUSTOMER_resources-to-import_stg-data-engg-gov-from_CUSTOMER.xlsx"

# Define the source URL for the storage container
deepclone_base_folder = "deepclone"
deepclone_staging_dbfs = f"dbfs:{migration_database_base}/{deepclone_base_folder}" 
deepclone_staging_url = f"https://{storage_account_name}.blob.core.windows.net/{container_name}/{deepclone_base_folder}"
deepclone_staging_status_database = f"dbfs:{migration_database_base}/deepclone_staging_status_database" 


create_table_sql = f"dbfs:{migration_database_base}/create_table_sql"


# COMMAND ----------

# gcp configs

# gcloud cli template:
gcp_job_sulfix = "_XYZ"
gcloud_template = "gcloud transfer jobs create --name " 
target_gcp_bucket = "gs://prod-us-CUSTOMER-data-engg"
gcp_checkpoint_migration_database = f"{target_gcp_bucket}/{container_name}/checkpoint_migration_database"
gcp_create_table_sql = f"{target_gcp_bucket}/{container_name}/create_table_sql"


# COMMAND ----------

# to delete
#csv_or_excel_path = "/dbfs/FileStore/CUSTOMER/CUSTOMER_resources_to_import_stg_data_engg_gov_from_CUSTOMER.xlsx"
