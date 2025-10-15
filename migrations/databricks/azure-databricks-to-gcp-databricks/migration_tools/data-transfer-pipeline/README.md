### Notebooks Summary and Requirements

#### 01a-azure-terraform_set-up.py
**Summary:**  
Initial setup of Azure resources using Terraform, creating necessary infrastructure components such as resource groups and storage accounts.

**Requirements:**  
- `pipeline_config`
- `terraform_exporter_temp_folder`
- `terraform_raw_source_folder`
- `terraform_filtered_resources_folder`
- `terraform_version`
- `terraform_url`
- `terraform_filename`
- `terraform_exporter_version`
- `terraform_exporter_url`
- `terraform_exporter_filename`
- `terraform_executable_path`

#### 01b-azure-terraform_extract_objects.py
**Summary:**  
Extract information about existing Azure objects using Terraform, querying Azure for resource details and outputting them in a structured format.

**Requirements:**  
- `pipeline_config`
- `terraform_exporter_temp_folder`
- `terraform_raw_source_folder`
- `terraform_filtered_resources_folder`
- `terraform_version`
- `terraform_url`
- `terraform_filename`
- `terraform_exporter_version`
- `terraform_exporter_url`
- `terraform_exporter_filename`
- `terraform_executable_path`

#### 02a-azure-create-spreadsheet-for-object-import-section.py
**Summary:**  
Create a spreadsheet for importing Azure object details, generating templates or populating spreadsheets with Azure data for review or automated processing.

**Requirements:**  
- `pipeline_config`
- `terraform_exporter_workspace_objects_to_export`
- `convert_user_id_to_email`
- `convert_user_id_to_email_method`
- `convert_user_id_to_email_spreadsheet`

#### 02b-azure-upload-spreadsheet.py
**Summary:**  
Upload the created or modified spreadsheet to Azure or another service for further use, integrating with Azure Storage or similar services.

**Requirements:**  
- `storage_account_name`
- `container_name`

#### 02c-azure-download-spreadsheet.py
**Summary:**  
Download a spreadsheet from Azure or another storage service for local processing or review.

**Requirements:**  
- `storage_account_name`
- `container_name`

#### 02d-azure-process-object-list.py
**Summary:**  
Process the list of Azure objects using the data in the downloaded spreadsheet, involving data transformation, validation, or preparation for further use.

**Requirements:**  
- `pipeline_config`
- `storage_account_name`
- `container_name`

#### 03a-azure-create-subset-of-terraform-objects.py
**Summary:**  
Create a subset of Azure objects defined in Terraform configurations, filtering or selectively deploying specific resources based on criteria or configuration.

**Requirements:**  
- `pipeline_config`
- `terraform_exporter_temp_folder`
- `terraform_raw_source_folder`
- `terraform_filtered_resources_folder`
- `terraform_version`
- `terraform_url`
- `terraform_filename`
- `terraform_exporter_version`
- `terraform_exporter_url`
- `terraform_exporter_filename`
- `terraform_executable_path`

#### 03b-azure-apply-user-mapping.py
**Summary:**  
Apply user mappings to the subset of Terraform objects, assigning roles, permissions, or other user-specific configurations based on mapping data.

**Requirements:**  
- `pipeline_config`
- `convert_user_id_to_email`
- `convert_user_id_to_email_method`
- `convert_user_id_to_email_spreadsheet`

#### 04-azure-deepclone-tables.py
**Summary:**  
Handle the deep cloning of tables in Azure, duplicating database tables, including their structure and data, to create backups or replicas.

**Requirements:**  
- `storage_account_name`
- `container_name`
- `deepclone_base_folder`
- `deepclone_staging_dbfs`
- `deepclone_staging_url`
- `deepclone_staging_status_database`

#### 05-gcp-sts-job-for-databricks_migration-support-databases.py
**Summary:**  
Set up STS jobs for Databricks migration, including configurations related to storage and job parameters.

**Requirements:**  
- `storage_account_name`
- `container_name`
- `checkpoint_migration_database`
- `deepclone_staging_status_database`
- `gcp_project_id`
- `gcp_target_bucket`
- `gcp_job_prefix`
- `gcp_job_sulfix`
- `gcp_secrets_prefix`
- `gcp_job_start_date`

#### 06-gcp-import-objects-in-gcp-ws.py
**Summary:**  
Import objects into the GCP workspace, utilizing environment configurations and Terraform setup.

**Requirements:**  
- `env`
- `terraform_exporter_temp_folder`
- `container_name`
- `migration_database_base`
- `gcp_target_bucket`

#### 07-gcp-create-set-owner-jobs.py
**Summary:**  
Create and set ownership for jobs in the GCP environment, including necessary pipeline configurations.

**Requirements:**  
- `pipeline_config`
- `container_name`
- `gcp_project_id`
- `gcp_target_bucket`

#### 08-gcp-create-sts-jobs.py
**Summary:**  
Create STS jobs within the GCP environment, leveraging various configurations for database checkpoints and job settings.

**Requirements:**  
- `checkpoint_migration_database`
- `gcp_project_id`
- `gcp_target_bucket`
- `gcp_job_prefix`
- `gcp_job_sulfix`
- `gcp_checkpoint_migration_database`
- `gcp_sts_job_create_status`
- `gcp_secrets_prefix`
- `gcp_job_start_date`

#### 09a-gcp_create-schema-and-databases.py
**Summary:**  
Create schemas and databases in GCP, using configurations for database checkpoints and SQL creation scripts.

**Requirements:**  
- `target_ws_name`
- `checkpoint_migration_database`
- `gcp_checkpoint_migration_database`
- `gcp_create_table_sql`

#### 09b-gcp_import_external_tables.py
**Summary:**  
Import external tables into GCP, utilizing SQL scripts for table creation and history tracking.

**Requirements:**  
- `gcp_create_table_sql`
- `gcp_create_tables_sql_history`