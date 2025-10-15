# Databricks notebook source
pip install Office365-REST-Python-Client

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %run ./00-config

# COMMAND ----------

from office365.runtime.auth.client_credential import ClientCredential
from office365.sharepoint.client_context import ClientContext
import json

# COMMAND ----------

secret = json.loads(dbutils.secrets.get(azure_ad_app_registration_secret_scope, azure_ad_app_registration_secret_name))
tenant_id = secret["tenant_id"]
client_id = secret["client_id"]
client_secret = secret["client_secret"]

# COMMAND ----------

# Create a client context with client credentials
ctx = ClientContext(sharepoint_site_url).with_credentials(ClientCredential(client_id, client_secret))

file_url = f"{sharepoint_site_url_path}/{ws_objects_spreadsheet_filename}"

# Download the file
response = ctx.web.get_file_by_server_relative_url(file_url).download(ws_objects_spreadsheet_folder).execute_query()

print(f"File has been downloaded to: {ws_objects_spreadsheet_folder}")
