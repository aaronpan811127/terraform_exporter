# Databricks notebook source
# MAGIC %md # Import Lib

# COMMAND ----------

# MAGIC %run ../cli-lib

# COMMAND ----------

# MAGIC %md # Auth examples

# COMMAND ----------

# MAGIC %md ## login using current notebook context (depreciated / unofficial way)

# COMMAND ----------

#auth using current notebook contenxt
api = DatabricksAPI.from_notebook_context()

# COMMAND ----------

# MAGIC %md ## login using azure cli backend

# COMMAND ----------

#auth using azure cli with interactive shell login
#cool way into logining into multiple workspaces, as long as your azure credentails allow it you can get into any workspace available from azure portal

#tenant you want to use 
tenant_id = "05d75c05-fa1a-42e7-9cf1-eb416c396f2d"

#azure databricks worskapce url you want to log into
#  if None, it will log into current workspace
#  otherwise it will log into workspace provided
host_name = "https://adb-3183148246676839.19.azuredatabricks.net"

api = DatabricksAPI.from_azure_interactive_login(tenant_id, host_name)

# COMMAND ----------

# MAGIC %md ## login using hostname and PAT/AAD token

# COMMAND ----------

#using standard dbr hostname, and PAT token auth (can also be AAD token, dbr api somehow figures this out as well)
host_name = "..."
token = '...'

#approach one
api = DatabricksAPI.from_token(host_name, token)

# COMMAND ----------

# MAGIC %md ## login from existing databricks-cli's ApiClient

# COMMAND ----------

dbr_cli_api_client = ApiClient(host="http://abc", token="dapi1234")
api = DatabricksAPI.from_api_client(dbr_cli_api_client)

# COMMAND ----------

# MAGIC %md # Clusters API Wrapper

# COMMAND ----------

# MAGIC %md ## Available commands

# COMMAND ----------

help(api.cluster_service)

# COMMAND ----------

# MAGIC %md ## Examples

# COMMAND ----------

#get all clusters
all_clusters = api.cluster_service.list_clusters()
all_clusters

# COMMAND ----------

#get cluster by name
my_cluster =  api.cluster_service.get_cluster_by_name("Grzegorz Rusin's Cluster")
my_cluster

# COMMAND ----------

#get clusters event log
api.cluster_service.get_events(my_cluster['cluster_id']]

# COMMAND ----------

# MAGIC %md # DBFS API Wrapper

# COMMAND ----------

# MAGIC %md ## Available commands

# COMMAND ----------

help(api.dbfs_service)

# COMMAND ----------

# MAGIC %md ## Examples

# COMMAND ----------

api.dbfs_service.list('/')

# COMMAND ----------

# MAGIC %md # Groups API (legacy)

# COMMAND ----------

# MAGIC %md ## Available commands

# COMMAND ----------

help(api.group_service)

# COMMAND ----------

# MAGIC %md ## Examples

# COMMAND ----------

api.group_service.get_groups()

# COMMAND ----------

api.group_service.get_groups_for_principal('grzegorz.rusin@databricks.com')

# COMMAND ----------

# MAGIC %md # Job API

# COMMAND ----------

# MAGIC %md ## Available commands

# COMMAND ----------

help(api.jobs_service)

# COMMAND ----------

# MAGIC %md ## Examples

# COMMAND ----------

api.jobs_service.list_jobs()

# COMMAND ----------

# MAGIC %md # Libraries API

# COMMAND ----------

# MAGIC %md ## Available commands

# COMMAND ----------

help(api.libraries_service)

# COMMAND ----------

# MAGIC %md ## Examples

# COMMAND ----------

api.libraries_service.all_cluster_statuses()

# COMMAND ----------

# MAGIC %md # Runs API

# COMMAND ----------

# MAGIC %md ## Available commands

# COMMAND ----------

help(api.runs_service)

# COMMAND ----------

# MAGIC %md ## Examples

# COMMAND ----------

# TODO

# COMMAND ----------

# MAGIC %md # Secrets API

# COMMAND ----------

# MAGIC %md ## Available commands

# COMMAND ----------

help(api.secret_service)

# COMMAND ----------

# MAGIC %md ## Examples

# COMMAND ----------

api.secret_service.list_scopes()

# COMMAND ----------

#see for more examples: ../create-keyvault-keys.py

# COMMAND ----------

# MAGIC %md # SCIM API

# COMMAND ----------

# MAGIC %md ## Available commands

# COMMAND ----------

help(api.scim_service)

# COMMAND ----------

# MAGIC %md ## Examples

# COMMAND ----------

api.scim_service.whoami()

# COMMAND ----------

#see for more examples: ../clone.secret-scopes.py

# COMMAND ----------

# MAGIC %md # Workspace API

# COMMAND ----------

# MAGIC %md ## Available commands

# COMMAND ----------

help(api.workspace_service)

# COMMAND ----------

# MAGIC %md ## Examples

# COMMAND ----------

api.workspace_service.list('/Users')

# COMMAND ----------

#see for more examples: ../clone.notebooks.py
