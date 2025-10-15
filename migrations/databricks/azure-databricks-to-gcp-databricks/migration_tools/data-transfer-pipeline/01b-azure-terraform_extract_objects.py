# Databricks notebook source
# MAGIC %run ./00-config

# COMMAND ----------

# Imports
import json
import os

# COMMAND ----------

# Dynamic config
context_json = dbutils.entry_point.getDbutils().notebook().getContext().toJson()

# Parse the JSON string
context = json.loads(context_json)

# Extract the workspace URL
databricks_workspace_url = f"https://{context['tags']['browserHostName']}"

# Get temporary token
databricks_token = context["extraContext"]["api_token"]

# COMMAND ----------

# Set OS variables
os.environ["DATABRICKS_HOST"]  = databricks_workspace_url
os.environ["DATABRICKS_TOKEN"] = databricks_token


#Create terraform raw files folder
terraform_working_folder = terraform_raw_source_folder
try:
    os.mkdir(path=terraform_working_folder)
except:
    os.mkdir(path=terraform_exporter_temp_folder)
    os.mkdir(path=terraform_working_folder)


# Set working folder
os.chdir(terraform_working_folder)

# Create the workspace working folder

# COMMAND ----------


# Run terraform exporter
os.system(f"""
          terraform-provider-databricks exporter \
              -skip-interactive \
              -exportDeletedUsersAssets \
              -listing {terraform_exporter_workspace_objects_to_export} \
              -services {terraform_exporter_workspace_objects_to_export}
          """)
