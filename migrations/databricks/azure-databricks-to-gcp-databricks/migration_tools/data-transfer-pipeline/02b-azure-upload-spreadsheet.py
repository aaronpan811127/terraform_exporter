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

ctx = ClientContext(sharepoint_site_url).with_credentials(ClientCredential(client_id, client_secret))
target_folder = ctx.web.get_folder_by_server_relative_url(sharepoint_site_library_path)
with open(ws_objects_spreadsheet_full_filename, 'rb') as content_file:
    file_content = content_file.read()
target_file = target_folder.upload_file(ws_objects_spreadsheet_filename, file_content).execute_query()
