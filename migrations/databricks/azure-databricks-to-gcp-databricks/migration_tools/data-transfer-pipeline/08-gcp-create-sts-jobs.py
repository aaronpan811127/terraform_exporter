# Databricks notebook source
# MAGIC %md
# MAGIC ## Create STS Jobs

# COMMAND ----------

# MAGIC %run ./00-utils-gcp-storage-transfer-service

# COMMAND ----------

# MAGIC %run ./00-config

# COMMAND ----------

from pyspark.sql import SparkSession, Row
from concurrent.futures import ThreadPoolExecutor, as_completed
from pyspark.sql.functions import col, lit
from datetime import datetime
import traceback
import json

# COMMAND ----------

# load Checkpoint database
df = spark.read.format("delta").load(gcp_checkpoint_migration_database)

# COMMAND ----------

# Filter the DataFrame for rows where transfer_method is 'deepclone'
commands_df = df.filter((col("does_location_exists") == True)).drop("transfer_data_command")
commands_info = commands_df.collect()


# COMMAND ----------

# to delete
commands_df.display()

# COMMAND ----------

# list of object to process
commands_info = commands_df.collect()

# COMMAND ----------

def gcp_create_daily_transfer_job(gcp_project_id, checkpoint_migration_database_obj, gcp_target_bucket, gcp_job_prefix, gcp_job_sulfix, gcp_secrets_prefix, gcp_job_start_date):
    # Reference: https://cloud.google.com/storage-transfer/docs/source-microsoft-azure
    obj = checkpoint_migration_database_obj

    gcp_sts_job_name = f"{gcp_job_prefix}--{obj.database}--{obj.name}_{gcp_job_sulfix}"
    gcp_sts_job_description = f"Data transfer from {obj.transfer_source_paramenter} to {obj.transfer_target_paramenter}"
    azureBlobStorageDataSourceContainer = obj.source_list[0]
    #azureBlobStorageDataSourcePath = obj.folder_location.replace(f"{obj.mount_point}/","") + "/"
    http_transfer_source = "https://" + obj.source_list[1] + "/"
    azureBlobStorageDataSourcePath = obj.transfer_source_paramenter.replace(http_transfer_source, "")
    azureBlobStorageDataSourceStorageAccount = obj.source_list[1].split(".")[0]
    gcsDataSinkBucketName = gcp_target_bucket.replace("gs://","")
    gcsDataSinkPath = f"{obj.database}/{obj.name}/"

    request_dict = {
            "request.transfer_job.project_id": gcp_project_id,
            "request.transfer_job.name": f"transferJobs/{gcp_sts_job_name}",
            "request.transfer_job.description": gcp_sts_job_description,
            "request.transfer_job.status":  "ENABLED",
            "request.transfer_job.transfer_spec.azure_blob_storage_data_source.container": azureBlobStorageDataSourceContainer,
            "request.transfer_job.transfer_spec.azure_blob_storage_data_source.path": azureBlobStorageDataSourcePath,
            "request.transfer_job.transfer_spec.azure_blob_storage_data_source.storage_account": azureBlobStorageDataSourceStorageAccount,
            "request.transfer_job.transfer_spec.gcs_data_sink.bucket_name": gcsDataSinkBucketName,
            "request.transfer_job.transfer_spec.gcs_data_sink.path": gcsDataSinkPath
        }

    # Initialize the client
    client = storage_transfer_v1.StorageTransferServiceClient()

    # Initialize request argument(s)
    try:
        request = storage_transfer_v1.CreateTransferJobRequest()

        request.transfer_job.project_id = gcp_project_id
        request.transfer_job.name = f"transferJobs/{gcp_sts_job_name}"
        request.transfer_job.description = gcp_sts_job_description
        request.transfer_job.status =  "ENABLED"
        request.transfer_job.logging_config.enable_onprem_gcs_transfer_logs = False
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
        status = "Success"
        

    except Exception as e:
        response = str(e)
        status = "Error"
   
    return (request_dict, response, status)


    

# Debugging
# for command_info in commands_info:
#     database = command_info.database
#     table_name = command_info.name
#     request, response = gcp_create_daily_transfer_job(gcp_project_id, command_info, gcp_target_bucket, gcp_job_prefix, gcp_job_sulfix, gcp_secrets_prefix, gcp_job_start_date)
#     print(request, response)


# COMMAND ----------

# Function to execute SQL command and return the result with additional information
def execute_command_and_return_info(command_info, gcp_project_id, gcp_target_bucket, gcp_job_prefix, gcp_job_sulfix, gcp_secrets_prefix, gcp_job_start_date):
    database = command_info.database
    table_name = command_info.name

    try:
        # Create the STS Job
        request, response, status = gcp_create_daily_transfer_job(gcp_project_id, command_info, gcp_target_bucket, gcp_job_prefix, gcp_job_sulfix, gcp_secrets_prefix, gcp_job_start_date)
        # Assuming successful execution, create a dictionary with the required information  
        info_dict = {
            "database": database,
            "table_name": table_name,
            "date": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "status": status,
            "error_message": str(response),
            "request": json.dumps(request)
        }
    except Exception as e:
        # In case of an error, capture the error message
        error_message = traceback.format_exc()
        # Create a dictionary with the error information
        info_dict = {
            "database": database,
            "table_name": table_name,
            "date": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "status": "Error",
            "error_message": str(error_message),
            "request": json.dumps(request)
        }
    # Convert the dictionary to a DataFrame
    info_df = spark.createDataFrame([Row(**info_dict)])
    return info_df

# List to hold the results DataFrames
results_dfs = []


# COMMAND ----------

# Create a thread pool and execute the SQL commands
import itertools
with ThreadPoolExecutor(max_workers=8) as executor:
    # Submit all SQL commands to the executor
    future_to_command_info = {
        executor.submit(
            execute_command_and_return_info, 
            cmd_info,
            gcp_project_id, gcp_target_bucket, gcp_job_prefix, gcp_job_sulfix, gcp_secrets_prefix, gcp_job_start_date
            ): cmd_info for cmd_info in commands_info
        }

    # As each command completes, collect the result DataFrame
    for future in as_completed(future_to_command_info):
        info_df = future.result()
        results_dfs.append(info_df)

# Concatenate the result DataFrames into a single DataFrame
final_df = None
for df in results_dfs:
    if final_df is None:
        final_df = df
    else:
        final_df = final_df.unionByName(df)

# COMMAND ----------

#save table
final_df.write.format("delta").mode("append").option("mergeSchema", "true").save(gcp_sts_job_create_status)
