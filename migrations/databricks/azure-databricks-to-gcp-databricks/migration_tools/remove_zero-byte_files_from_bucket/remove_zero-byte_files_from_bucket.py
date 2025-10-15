# Databricks notebook source
pip install google-cloud-storage

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

from google.cloud import storage


# COMMAND ----------

# Configuration

bucket_name = "dev-us-CUSTOMER-data-engg"
prefix_ignore = ["__unitystorage", ".parquet", ".json"]
#prefix = 'databricks-migration/'
prefix = ""

# COMMAND ----------

client = storage.Client()
bucket = client.bucket(bucket_name)

# List all objects in the specified bucket using the prefix
blobs = list(client.list_blobs(bucket, prefix=prefix))

blob_names = [ blob.name for blob in blobs ]

# COMMAND ----------

# Find zero-byte files
zero_byte_files = []

for blob in blobs:
    if blob.size == 0:
        if any(prefix in blob.name for prefix in prefix_ignore):
            pass
        else:
            if blob.name.endswith("/"):
                continue
            zero_byte_files.append(blob.name)

zero_byte_files.sort(reverse=True)

# COMMAND ----------

# Consider only empty files that matche with folder names as condidates to delete
from multiprocessing import Pool

def check_and_append(zero_byte_file):
    if any(zero_byte_file + "/" in prefix for prefix in blob_prefixes):
        return zero_byte_file
    return None

zero_byte_files_to_delete = []
blob_prefixes = set(blob + "/" for blob in blob_names)

with Pool(processes=8) as pool:
    results = pool.map(check_and_append, zero_byte_files)
zero_byte_files_to_delete = [result for result in results if result is not None]

# COMMAND ----------

# Delete the identified zero-byte files
import datetime
deleted_files_status = []

for file_name in zero_byte_files_to_delete:
    blob = bucket.blob(file_name)
    try:
        blob.delete()
        deleted_files_status.append({
            "bucket": bucket_name,
            "blob_name": blob.name,
            "blob_size": blob.size,
            "blob_delete_status": "OK",
            "blob_delete_message": None,
            "blob_delete_time": datetime.datetime.now() 
        })
    except Exception as e:
        deleted_files_status.append({
            "bucket": bucket_name,
            "blob_name": blob.name,
            "blob_size": blob.size,
            "blob_delete_status": "FAILED",
            "blob_delete_message": str(e),
            "blob_delete_time": datetime.datetime.now() 
        })


# COMMAND ----------

# Saving results

import pyspark.sql.types as T
schema = T.StructType([
    T.StructField("bucket", T.StringType(), True),
    T.StructField("blob_name", T.StringType(), True),
    T.StructField("blob_size", T.LongType(), True),
    T.StructField("blob_delete_status", T.StringType(), True),
    T.StructField("blob_delete_message", T.StringType(), True),
    T.StructField("blob_delete_time", T.TimestampType(), True)
])

(
    spark.createDataFrame(data=deleted_files_status, schema=schema)
    .write.mode("append")
    .format("delta")
    .save(f"gs://{bucket_name}/databricks-migration/deleted_empty_files_status")
)
