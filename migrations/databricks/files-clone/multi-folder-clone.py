# Databricks notebook source
# MAGIC %md ## Non Delta Managed Folder Cloning - Multiple Folders

# COMMAND ----------

# MAGIC %run ./lib

# COMMAND ----------

# MAGIC %run ../common

# COMMAND ----------

df_non_delta_tables = spark.sql(f"""
  select distinct 
    db_name
    ,table_name
    ,describe_detail['Provider'] as provider
    ,replace(describe_detail['Location'], 'dbfs:/', '/dbfs/') as src_location
    ,replace(describe_detail['Location'], 'dbfs:/', '/dbfs/{PathRegistry.dbfs_files_clone_data_path}/') as dst_location
  from delta.`{PathRegistry.metastore_export_bronze_path}`
  where describe_detail['Provider'] <> 'delta'
  and describe_detail['Type'] = 'MANAGED'
  """)

non_delta_tables = [
  x.asDict()
  for x in df_non_delta_tables.collect()
]

display(df_non_delta_tables)

# COMMAND ----------

dbutils.fs.rm('/migration')

# COMMAND ----------

import pyspark.sql.functions as F
from joblib import Parallel, delayed
from datetime import datetime

copy_tasks = [
  delayed(rsync_folder)(src_path=r['src_location'], dst_path=r['dst_location'])
  for r in non_delta_tables
]

#using 8 threads, probably worth having 4x threads the cores on the cluster
copy_results = Parallel(n_jobs=32, backend="threading", verbose=100)(copy_tasks)
copy_results

# COMMAND ----------

# MAGIC %md # TODO: SAVE SUMMARY
