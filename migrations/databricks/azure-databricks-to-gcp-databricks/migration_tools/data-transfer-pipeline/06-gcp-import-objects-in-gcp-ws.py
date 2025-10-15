# Databricks notebook source
# MAGIC %run ./00-config

# COMMAND ----------

# MAGIC %run ./00-delete_empty_files_recursive

# COMMAND ----------

# MAGIC %run ./01a-azure-terraform_set-up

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

# # Workspace name (not in use)
# databricks_workspace_name = context["extraContext"]["api_token"]

# COMMAND ----------

# Set OS variables
os.environ["DATABRICKS_HOST"]  = databricks_workspace_url
os.environ["DATABRICKS_TOKEN"] = databricks_token


#Terraform raw files folder
terraform_working_folder = f"{terraform_exporter_temp_folder}/terraform-filtered-resources"

# COMMAND ----------

#create localdir 
dbutils.fs.mkdirs(migration_database_base)

local_terraform_exporter_folder = terraform_exporter_temp_folder.split("/")[-1]
source = f"{gcp_target_bucket}/{container_name}/{local_terraform_exporter_folder}"
target = f"dbfs:{migration_database_base}/{local_terraform_exporter_folder}"

# COMMAND ----------

#remove unecessary empty files from the base migration container.
delete_empty_files_recursive(base_path=f"{gcp_target_bucket}/{container_name}", debug=True)

# COMMAND ----------

#copy all files to import
dbutils.fs.cp(source, target, True)

# COMMAND ----------

# Set working folder
os.chdir(terraform_working_folder)

# COMMAND ----------


# Run terraform init
os.system(f"""
          terraform init
          """)

# COMMAND ----------


# Run terraform
os.system(f"""
          terraform apply -auto-approve
          """)
