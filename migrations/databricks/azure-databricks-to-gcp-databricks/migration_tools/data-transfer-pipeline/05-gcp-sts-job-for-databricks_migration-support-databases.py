# Databricks notebook source
# MAGIC %run ./00-utils-gcp-storage-transfer-service

# COMMAND ----------

# MAGIC %run ./00-config

# COMMAND ----------

import time

# COMMAND ----------

# Add STS job migration_job--databricks-migration_databases
gcp_sts_job_name = f"{gcp_job_prefix}--databricks-migration_databases_{gcp_job_sulfix}"
gcsDataSinkBucketName = gcp_target_bucket.replace("gs://","")
gcp_sts_job_description = f"Data transfer of support databases in the Azure Storage account container databricks-migration to gs://{gcsDataSinkBucketName}/databricks-migration"
azureBlobStorageDataSourceStorageAccount = storage_account_name
azureBlobStorageDataSourceContainer = container_name
gcsDataSinkPath = f"{container_name}/"

# Initialize the client
client = storage_transfer_v1.StorageTransferServiceClient()

# Initialize request argument(s)
request = storage_transfer_v1.CreateTransferJobRequest()

request.transfer_job.project_id = gcp_project_id
request.transfer_job.name = f"transferJobs/{gcp_sts_job_name}"
request.transfer_job.description = gcp_sts_job_description
request.transfer_job.status =  "ENABLED"
request.transfer_job.logging_config.enable_onprem_gcs_transfer_logs = False
request.transfer_job.transfer_spec.azure_blob_storage_data_source.container = azureBlobStorageDataSourceContainer
request.transfer_job.transfer_spec.azure_blob_storage_data_source.storage_account = azureBlobStorageDataSourceStorageAccount
request.transfer_job.transfer_spec.azure_blob_storage_data_source.credentials_secret = gcp_get_secret_id(gcp_project_id, f"{gcp_secrets_prefix}{azureBlobStorageDataSourceContainer}")
request.transfer_job.transfer_spec.gcs_data_sink.bucket_name = gcsDataSinkBucketName
request.transfer_job.transfer_spec.gcs_data_sink.path = gcsDataSinkPath
request.transfer_job.transfer_spec.transfer_options.delete_objects_unique_in_sink = True
request.transfer_job.transfer_spec.object_conditions.include_prefixes = [
        "checkpoint_migration_database",
        "deepclone_staging_status_database",
        "terraform-exporter"
      ]
request.transfer_job.schedule.repeat_interval = "86400s"
request.transfer_job.schedule.schedule_start_date = {
        "year": gcp_job_start_date.year,
        "month": gcp_job_start_date.month,
        "day": gcp_job_start_date.day,
    }
request.transfer_job.schedule.start_time_of_day = {
        "hours": gcp_job_start_date.hour,
        "minutes": gcp_job_start_date.minute,
        "seconds": gcp_job_start_date.second,
    }

response = client.create_transfer_job(request=request)

# COMMAND ----------

# # Run the transfer job

transfer_operation = client.run_transfer_job(
    request=storage_transfer_v1.RunTransferJobRequest(
        project_id=gcp_project_id,
        job_name=f"transferJobs/{gcp_sts_job_name}",
    )
)

print(f"Started transfer operation: {transfer_operation.operation.name}")
