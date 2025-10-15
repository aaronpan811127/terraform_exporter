# Databricks notebook source
# MAGIC %md
# MAGIC ## Imports

# COMMAND ----------

import requests
import time
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql.functions import col

# COMMAND ----------

# MAGIC %md
# MAGIC ## Import util

# COMMAND ----------

# MAGIC %run ../utils/util

# COMMAND ----------

# MAGIC %md
# MAGIC ## Widgets

# COMMAND ----------

dbutils.widgets.dropdown("resend_command_time", "2", ["1", "2", '3', "4", "5", "6", "7", "8", "9", "10"], "Resend command time (minutes)")
dbutils.widgets.dropdown("cluster_start_time", "6", ["2", "4", '6', "8", "10", "12", "14", "16", "18", "20"], "Cluster start time (minutes)")

# COMMAND ----------

# MAGIC %md
# MAGIC ##Variables

# COMMAND ----------


resend_command_time = int(dbutils.widgets.get("resend_command_time")) * 60
cluster_start_time = int(dbutils.widgets.get("cluster_start_time")) * 60

code = """databases = spark.sql("show databases").collect()

for database in databases:
    tables = spark.sql(f"show tables from {database['databaseName']}").filter("isTemporary = false").collect()
    for table in tables:
        idExists = False
        try:
            spark.sql(f"select count(*) from {database['databaseName']}.{table['tableName']}")
            idExists = True
        except:
            idExists = False
            
        if idExists == False:
            print(f"{database['databaseName']}.{table['tableName']}")"""

# COMMAND ----------

# MAGIC %md
# MAGIC ##Workspaces to analyze

# COMMAND ----------

dfBootstrap = getBootstrapDataFrame()
display(dfBootstrap)

# COMMAND ----------

# MAGIC %md
# MAGIC ##Code execution

# COMMAND ----------

# create clusters (single node) in all workspaces
result_clusters = create_clusters(dfBootstrap, cluster_conf)
df_clusters = spark.createDataFrame(result_clusters)
display(df_clusters.select("workspace_url", "cluster_id"))

# COMMAND ----------

#check clusters status
df_clusters = df_clusters.filter("cluster_id IS NOT NULL")
clusters_status_result = check_clusters_status(df_clusters, cluster_start_time)
df_active_clusters = spark.createDataFrame(clusters_status_result)
display(df_active_clusters.select("workspace_url", "cluster_id", "status"))

# COMMAND ----------

#send commands for all workspaces
df_active_clusters = df_active_clusters.filter("status = 'RUNNING'")
result_send_command = send_commands(df_active_clusters, code)
df_send_command = spark.createDataFrame(result_send_command)
display(df_send_command.select("workspace_url", "cluster_id", "context_id", "command_id"))

# COMMAND ----------


#get commands results and show DataFrame with the results
df_send_command = df_send_command.filter("command_id IS NOT NULL") 
result_get_commands = get_commands_result(df_send_command, resend_command_time)
df_get_commands = spark.createDataFrame(result_get_commands)
display(df_get_commands.select("workspace_url", "results"))

#delete clusters created
delete_clusters(df_clusters)
