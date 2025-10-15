# Databricks notebook source
# MAGIC %pip install azure-keyvault-secrets azure-identity xlrd openpyxl

# COMMAND ----------

# MAGIC %run ./cli-lib

# COMMAND ----------

# DBTITLE 1,These credentials will be used for updating all keyvaults
#SPN access to keyvault is define here
tenant_id = "05d75c05-fa1a-42e7-9cf1-eb416c396f2d"
client_id = dbutils.secrets.get('gcss_secret', 'data-client-id')
client_secret = dbutils.secrets.get('gcss_secret', 'data-client-secret')

# COMMAND ----------

# DBTITLE 1,Build databricks scope to key vault url xref
api = DatabricksAPI.from_notebook_context()

scope_to_kv_url_xref = {
  x['name']: x['keyvault_metadata']['dns_name']
  for x in api.secret_service.list_scopes()['scopes']
  if 'keyvault_metadata' in x 
}

scope_to_kv_url_xref

# COMMAND ----------

# DBTITLE 1,Load secerts to create from excel file
import requests
import pandas as pd

#handle files
pdf = pd.read_excel('/dbfs/FileStore/Maestro_prod_gen1_mounts_29_11_2022__8_.xlsx', sheet_name='mount_secrets_url')

pdf = pdf.where(pd.notnull(pdf), None)
records = pdf.to_dict('records')
display(records)

# COMMAND ----------

# DBTITLE 1,Do the creation
import os
from azure.keyvault.secrets import SecretClient
from azure.identity import ClientSecretCredential

for r in records:
  scope = r.get('scope')
  key_vault_name = r.get('key_vault_name')
  secret_name = r.get('secret_name')
  secret_value = r.get('secret_value')

  key_vault_url = f"https://{key_vault_name}.vault.azure.net" if key_vault_name else scope_to_kv_url_xref.get(scope)
  if not key_vault_url:
    raise ValueError('could not get key vault url for:', r)

  if not secret_name or not secret_value:
    raise ValueError('could not get secret name or value for:', r)

  credential = ClientSecretCredential(tenant_id=tenant_id, client_id=client_id, client_secret=client_secret)
  client = SecretClient(vault_url=key_vault_url, credential=credential)
  client.set_secret(secret_name, secret_value)
  print(f"created: {key_vault_url=}, {secret_name=}, {secret_value=}")
