# Databricks notebook source
# MAGIC %run ./cli-lib

# COMMAND ----------

# DBTITLE 1,Source scopes connection
#source security
#TODO: dapi tokens and source urls should be held in KV...

#ddatalake
s_api = DatabricksAPI.from_azure_interactive_login("05d75c05-fa1a-42e7-9cf1-eb416c396f2d", "https://adb-3183148246676839.19.azuredatabricks.net")

#source scopes
source_scopes = s_api.secret_service.list_scopes().get('scopes', [])
source_scopes

# COMMAND ----------

# DBTITLE 1,Target scopes connection
#target security, only for scope creating az AAD login is required
#for other cloning, .from_token(...) or .from_notebook_context() is enough
t_api = DatabricksAPI.from_azure_interactive_login("05d75c05-fa1a-42e7-9cf1-eb416c396f2d")

# COMMAND ----------

target_scopes = t_api.secret_service.list_scopes().get('scopes', [])
target_scopes

# COMMAND ----------

# DBTITLE 1,Clone with dry_run=True
#dry run = True => just displays
t_api.secret_service.batch_clone_secret_scopes(source_scopes, dry_run=True)

# COMMAND ----------

dbutils.secrets.listScopes()
