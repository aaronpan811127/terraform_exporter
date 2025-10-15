# Databricks notebook source
# MAGIC %md ## Non Delta Managed Table Cloning - Tests

# COMMAND ----------

# MAGIC %run ./lib

# COMMAND ----------

# MAGIC %run ../common

# COMMAND ----------

src_path = 'dbfs:/user/hive/warehouse/connected_vessel.db/9411381_imo/'
  
dst_path = src_path.replace('dbfs:/', f'/dbfs/{PathRegistry.dbfs_files_clone_data_path}/')
src_path = src_path.replace('dbfs:/', '/dbfs/')

#internally uses linux command rsync for synchronizing two directories
rsync_folder(src_path=src_path, dst_path=dst_path)

# COMMAND ----------

# MAGIC %sh ls -al /dbfs//mnt/migration-stg/3183148246676839/dbfs_clone/files_clone.data/user/hive/warehouse/connected_vessel.db/9411381_imo/

# COMMAND ----------


