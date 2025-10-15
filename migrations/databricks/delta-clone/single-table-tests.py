# Databricks notebook source
# DBTITLE 1,Import helper code
# MAGIC %run ./lib

# COMMAND ----------

# MAGIC %run ../common

# COMMAND ----------

# MAGIC %md ## Clone syntax & pricing
# MAGIC CREATE OR REPLACE TABLE **target_table** DEEP CLONE **source_table**
# MAGIC - where **target_table** or **source_table** can be either **dbname.table_name** or **delta.`/path/to/a/table`**
# MAGIC 
# MAGIC **Benchmark on 11.3LTS single node, 600 files, 53 GB**
# MAGIC - F16      :  2.88 ..  2.66min, €1.892/hour
# MAGIC - F4       : 10.64 .. 10.00min, €0.473/hour 
# MAGIC - E16      :  2.72 ..  2.42min, €3.376/hour
# MAGIC - E16photon: no difference to E16
# MAGIC 
# MAGIC 
# MAGIC - F16, single node, 621 GB (300k files), 2h20m ~ 5 euros :)

# COMMAND ----------

# DBTITLE 1,Try cloning single table
clone_or_sync_table(
  src_location='dbfs:/user/hive/warehouse/connected_vessel.db/9694579_imo_hist'
  ,dst_location=f'dbfs:{PathRegistry.dbfs_delta_clone_data_path}/user/hive/warehouse/connected_vessel.db/9694579_imo_hist'
)

# COMMAND ----------

#2nd run should clone nothing
clone_or_sync_table(
  src_location='dbfs:/user/hive/warehouse/connected_vessel.db/9694579_imo_hist'
  ,dst_location=f'dbfs:{PathRegistry.dbfs_delta_clone_data_path}/user/hive/warehouse/connected_vessel.db/9694579_imo_hist'
)

# COMMAND ----------

# DBTITLE 1,Example of cloned table, where multiple delta clones were ran
# MAGIC %sql describe history delta.`dbfs:${PathRegistry.dbfs_delta_clone_data_path}/user/hive/warehouse/connected_vessel.db/9694579_imo_hist`

# COMMAND ----------


