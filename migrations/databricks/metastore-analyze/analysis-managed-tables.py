# Databricks notebook source
# MAGIC %sql
# MAGIC 
# MAGIC CREATE OR REPLACE TEMP VIEW hmsdump AS
# MAGIC select 
# MAGIC   *
# MAGIC from delta.`/migration/hive-metastore/bronze`
# MAGIC where timestamp = (select max(timestamp) from delta.`/migration/hive-metastore/bronze`)
# MAGIC and describe_detail['Type'] <> 'VIEW'

# COMMAND ----------

# MAGIC %sql
# MAGIC 
# MAGIC select count(1)
# MAGIC from hmsdump

# COMMAND ----------

# MAGIC %sql
# MAGIC 
# MAGIC select describe_detail['Provider'], count(1) as cnt 
# MAGIC from hmsdump
# MAGIC where describe_detail['Type'] = 'MANAGED'
# MAGIC group by 1

# COMMAND ----------

# MAGIC %sql
# MAGIC 
# MAGIC select *
# MAGIC from hmsdump
# MAGIC where describe_detail['Type'] = 'MANAGED'
# MAGIC and describe_detail['Provider'] <> 'delta'

# COMMAND ----------

# MAGIC %sh du -s /user/hive/warehouse/raw_glsm_proc.db/purchaserequisitions

# COMMAND ----------

# MAGIC %sh du -sh --help

# COMMAND ----------



# COMMAND ----------

import commands



# COMMAND ----------

# MAGIC %sql
# MAGIC 
# MAGIC select *
# MAGIC from delta.`/mnt/raw_gcss_raw/hive-metastore/bronze`

# COMMAND ----------


