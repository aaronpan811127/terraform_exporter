# Databricks notebook source
pip install python-hcl2 openpyxl

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %run ./00-config

# COMMAND ----------

import sys
import pandas as pd
import hcl2
import os
import json
import shutil

# COMMAND ----------

def ensure_directory_exists(directory):
    """Ensure the specified directory exists, create it if it does not."""
    if not os.path.exists(directory):
        os.makedirs(directory)

def read_file(file_path, sheet_name=None):
    """Read a file based on its extension, forcing all columns to be strings."""
    if file_path.endswith(".csv"):
        return pd.read_csv(file_path, dtype=str)
    elif file_path.endswith(".xlsx") or file_path.endswith(".xls"):
        # Use the specified sheet name for Excel files, forcing all columns to be strings
        return pd.read_excel(file_path, sheet_name=sheet_name, dtype=str)
    else:
        raise ValueError("Unsupported file type. Only .csv, .xlsx, and .xls are supported.")

def filter_terraform_files(source_dir, dest_dir_name, resource_ids):
    """Filter Terraform files based on resource IDs."""
    dest_dir = os.path.join(source_dir, dest_dir_name)
    ensure_directory_exists(dest_dir)
    for filename in os.listdir(source_dir):
        if filename.endswith(".tf"):
            source_path = os.path.join(source_dir, filename)
            dest_path = os.path.join(dest_dir, filename)
            dest_path = f"{dest_path}.json"
            with open(source_path, "r") as source_file:
                content = source_file.read()
                parsed_content = hcl2.loads(content)
                filtered_content = {"resource": []}
                
                for rt in parsed_content.get("resource", {}):
                    resource_type = list(rt.keys())[0]
                    current_resource = rt[resource_type]
                    
                    # for current_resource in parsed_content_list:
                    for resource_name, resource_body in current_resource.items():
                        if resource_name in resource_ids:
                            filtered_content["resource"].append({resource_type: {resource_name: resource_body}})
                if filtered_content == {"resource": []}:
                    continue
                with open(dest_path, "w") as dest_file:
                    print(json.dumps(filtered_content, indent=4), file=dest_file)

# COMMAND ----------

def _createDataFrameBasedOnConfig(dfp, pipeline_config):
  """
  Return a Pandas dataframe based on pipeline_config
  """
  if pipeline_config["migrate_workspace_as_is"]:
      return dfp
  else:
      return dfp[dfp["Should_be_imported"].str.lower() == "yes"]

# COMMAND ----------

# Specify the sheet name for Excel files
sheet_name = "Terraform" if ws_objects_spreadsheet_full_filename.endswith(".xlsx") or ws_objects_spreadsheet_full_filename.endswith(".xls") else None

# Read resource IDs from CSV/Excel, specifying the sheet name for Excel files
df = read_file(ws_objects_spreadsheet_full_filename, sheet_name=sheet_name)

# Filter the DataFrame for rows where "Should be imported?" is "yes"
df_filtered = _createDataFrameBasedOnConfig(df, pipeline_config)
if df_filtered.empty:
    print(f"No resources to be imported in the file: {ws_objects_spreadsheet_full_filename}")
    sys.exit(1)
resource_ids = df_filtered["source_system_resource_id"].tolist()

# COMMAND ----------

# Filter and write Terraform files
filter_terraform_files(terraform_raw_source_folder, terraform_filtered_resources_folder, resource_ids)

# COMMAND ----------

# copy databricks.tf (principal terraform config) and all subdirs
shutil.copy(f"{terraform_raw_source_folder}/databricks.tf", terraform_filtered_resources_folder)

# COMMAND ----------

#copy directories dependencies
def list_directories(path):
    return [name for name in os.listdir(path) if os.path.isdir(os.path.join(path, name))]
directories = list_directories(terraform_raw_source_folder)

for dir in directories:
    src = f"{terraform_raw_source_folder}/{dir}"
    dst = f"{terraform_filtered_resources_folder}/{dir}"
    shutil.copytree(src, dst)

