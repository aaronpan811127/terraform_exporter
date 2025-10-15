# Databricks notebook source
from datetime import datetime
import pytz

# COMMAND ----------

#General config

#environment (dev, stg, prod)
env = "stg"

# COMMAND ----------

#Pipeline Config
pipeline_config = {
    "migrate_workspace_as_is": False, # if False, the excel file for custom migration must have object selection.
    "source_workspace": "stg-data-engg-gov",
    "source_workspace_url": "https://XYZ.azuredatabricks.net/", # Azure STG
    "source_workspace_pat_gcp_secrets_manager_name": "databricks-migration-source-ws-pat",
    "target_workspace": "stg-us-CUSTOMER-data-engg",
    "target_workspace_url": "https://XYZ.gcp.databricks.com/", # GCP STG
    "convert_user_id_to_email": True,
    "convert_user_id_to_email_method": "Spreadsheet", # Can be Azure_AD or Spreadsheet.
    "convert_user_id_to_email_spreadsheet": "/dbfs/FileStore/databricks-migration/CUSTOMER_user_mapping.xlsx" # Only needed if convert_user_id_to_email_method equals to Spreadsheet
}

# COMMAND ----------

# Terraform setup

# Terraform temporary folder (DBFS)
terraform_exporter_temp_folder = "/dbfs/mnt/databricks-migration/terraform-exporter"
terraform_raw_source_folder = f"{terraform_exporter_temp_folder}/raw"
terraform_filtered_resources_folder = f"{terraform_exporter_temp_folder}/terraform-filtered-resources"  # Name of the destination directory to be created inside the source directory

# Select which object types will be exported from the workspace.
# Usefull when running an AS-IS migration
# Defaults to: "sql-alerts,mlflow-webhooks,jobs,sql-dashboards,dlt,model-serving,sql-queries,notebooks,storage,models"
terraform_exporter_workspace_objects_to_export = "notebooks"


# URL for the Terraform binary for Linux AMD64
terraform_version = "1.8.3"
terraform_url = f"https://releases.hashicorp.com/terraform/{terraform_version}/terraform_{terraform_version}_linux_amd64.zip"
terraform_filename = "terraform.zip"


# Terraform Exporter URL
terraform_exporter_version = "1.43.0"
terraform_exporter_url = f"https://github.com/databricks/terraform-provider-databricks/releases/download/v{terraform_exporter_version}/terraform-provider-databricks_{terraform_exporter_version}_linux_amd64.zip"
terraform_exporter_filename = "terraform-provider-databricks.zip"

# Unzip set up
terraform_extract_to = "/usr/local/bin"
#terraform_zip_path = 'terraform.zip'

# COMMAND ----------

# UCX Schema / Database name
ucx_database_name = "ucx"

# COMMAND ----------

# Migration list of objects Spreadsheet config
source_ws_name = pipeline_config["source_workspace"]
target_ws_name = pipeline_config["target_workspace"]
ws_objects_spreadsheet_filename = f"objects_migration_from_{source_ws_name}_to_{target_ws_name}.xlsx"
ws_objects_spreadsheet_folder = terraform_exporter_temp_folder + "/objects_spreadsheet"
ws_objects_spreadsheet_full_filename = f"{ws_objects_spreadsheet_folder}/{ws_objects_spreadsheet_filename}"

# Sharepoint site and location config - For custom migration
sharepoint_site_url_base = "https://XYZ.sharepoint.com"
sharepoint_site_url_path = "/sites/XYZ"
sharepoint_site_url = f"{sharepoint_site_url_base}{sharepoint_site_url_path}"
sharepoint_site_library_path = "/Shared Documents"

# COMMAND ----------

# Azure configs

# Staging container config
storage_account_name = "stgdataengggov"
container_name = "databricks-migration"

migration_database_base = f"/mnt/{container_name}"
checkpoint_migration_database = f"dbfs:{migration_database_base}/checkpoint_migration_database" 


# Define the source URL for the storage container
deepclone_base_folder = "deepclone"
deepclone_staging_dbfs = f"dbfs:{migration_database_base}/{deepclone_base_folder}" 
deepclone_staging_url = f"https://{storage_account_name}.blob.core.windows.net/{container_name}/{deepclone_base_folder}"
deepclone_staging_status_database = f"dbfs:{migration_database_base}/deepclone_staging_status_database" 


# Azure AD (Entra ID) App Registration to access Sharepoint and Azure AD users metadata.
# Databricks secrets with the following format has be like:
# {
#   tenant_id: "",
#   client_id: "",
#   client_secret: ""
# } 
azure_ad_app_registration_secret_scope = "databricks-migration-scope"
azure_ad_app_registration_secret_name  = "databricks-migration-azure_ad_app_registration_secret_name"


# COMMAND ----------

# GCP configs

# GCP project (always use complete names for GCP projects)
gcp_project_id = f"stg-us-CUSTOMER-data-engg"
gcp_target_bucket = f"gs://stg-us-CUSTOMER-data-engg"
# gcloud cli template:
gcp_job_prefix = "migration_job"
gcp_job_sulfix = "aa00b"
gcp_cluster_policy_id = "000FD4E3E9FC73EB" # Stage small_policy_id

gcloud_template = "gcloud transfer jobs create --name " 
gcp_checkpoint_migration_database = f"{gcp_target_bucket}/{container_name}/checkpoint_migration_database"

gcp_create_table_sql = f"{gcp_target_bucket}/{container_name}/create_table_sql"
gcp_create_tables_sql_history = f"{gcp_target_bucket}/{container_name}/create_tables_sql_history"
gcp_sts_job_create_status = f"{gcp_target_bucket}/{container_name}/gcp_sts_job_create_status"
gcp_secrets_prefix = "databricks-migration-azure-container-"
gcp_deepclone_staging_status_database = f"{gcp_target_bucket}/{container_name}/deepclone_staging_status_database"


gcp_job_start_date = datetime(
        2024, 3, 26, 10, 0, 0, tzinfo=pytz.timezone("America/Chicago")
    )
