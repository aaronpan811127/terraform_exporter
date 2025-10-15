# Databricks notebook source
# MAGIC %run ./00-utils-gcp-secrets-manager

# COMMAND ----------

pip install google-cloud google-cloud-storage-transfer


# COMMAND ----------

from google.cloud import storage_transfer_v1
import pytz


def gcp_create_daily_transfer_job(gcp_project_id, checkpoint_migration_database_obj, gcp_target_bucket, gcp_job_prefix, gcp_job_sulfix, gcp_secrets_prefix, gcp_job_start_date):
    # Reference: https://cloud.google.com/storage-transfer/docs/source-microsoft-azure
    obj = checkpoint_migration_database_obj

    gcp_sts_job_name = f"{gcp_job_prefix}--{obj.database}--{obj.name}_{gcp_job_sulfix}"
    gcp_sts_job_description = f"Data transfer from {obj.transfer_source_paramenter} to {obj.transfer_target_paramenter}"
    azureBlobStorageDataSourceContainer = obj.source_list[0]
    azureBlobStorageDataSourcePath = obj.folder_location.replace(f"{obj.mount_point}/","") + "/"
    azureBlobStorageDataSourceStorageAccount = obj.source_list[1].split(".")[0]
    gcsDataSinkBucketName = gcp_target_bucket.replace("gs://","")
    gcsDataSinkPath = f"{obj.database}/{obj.name}/"


    # Initialize the client
    client = storage_transfer_v1.StorageTransferServiceClient()

    # Initialize request argument(s)
    request = storage_transfer_v1.CreateTransferJobRequest()

    request.transfer_job.project_id = gcp_project_id
    request.transfer_job.name = f"transferJobs/{gcp_sts_job_name}"
    request.transfer_job.description = gcp_sts_job_description
    request.transfer_job.status =  "ENABLED"
    request.transfer_job.logging_config.enable_onprem_gcs_transfer_logs = True
    request.transfer_job.transfer_spec.azure_blob_storage_data_source.container = azureBlobStorageDataSourceContainer
    request.transfer_job.transfer_spec.azure_blob_storage_data_source.path = azureBlobStorageDataSourcePath
    request.transfer_job.transfer_spec.azure_blob_storage_data_source.storage_account = azureBlobStorageDataSourceStorageAccount
    request.transfer_job.transfer_spec.azure_blob_storage_data_source.credentials_secret = gcp_get_secret_id(gcp_project_id, f"{gcp_secrets_prefix}{azureBlobStorageDataSourceContainer}")
    request.transfer_job.transfer_spec.gcs_data_sink.bucket_name = gcsDataSinkBucketName
    request.transfer_job.transfer_spec.gcs_data_sink.path = gcsDataSinkPath
    request.transfer_job.transfer_spec.transfer_options.delete_objects_unique_in_sink = True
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
    return (request, response)
