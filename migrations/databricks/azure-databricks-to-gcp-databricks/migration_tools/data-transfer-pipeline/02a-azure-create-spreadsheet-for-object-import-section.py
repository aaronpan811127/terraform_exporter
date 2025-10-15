# Databricks notebook source
pip install python-hcl2 openpyxl xlsxwriter

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %run ./00-config

# COMMAND ----------

import hcl2
import os
import argparse
import pandas as pd
import xlsxwriter
import shutil

# COMMAND ----------

# Assign the debug flag and config_directory based on command line arguments
debug_mode = False
config_directory = terraform_raw_source_folder

# COMMAND ----------

# Dynamically listing Terraform configuration files in the specified directory
source_files = [f for f in os.listdir(config_directory) if f.endswith('.tf')]

# COMMAND ----------

terraform_resource_type_mapping = {
    "databricks_cluster_policy": "name",
    "databricks_instance_pool": "instance_pool_name",
    "databricks_global_init_script": "name",
    "databricks_dbfs_file": "path",
    "databricks_sql_query": "name",
    "databricks_sql_endpoint": "name",
    "databricks_sql_widget": "title",
    "databricks_sql_visualization": "name",
    "databricks_sql_dashboard": "name",
    "databricks_sql_alert": "name",
    "databricks_notebook": "path",
    "databricks_workspace_file": "path",
    "databricks_cluster": "cluster_name",
    "databricks_job": "name",
}

terraform_resource_type_skip_list = [
    "databricks_sql_global_config",
    "databricks_workspace_conf",
]


# COMMAND ----------

# run the python code to summarize terraform files.(report_terraform_resources.py)

# CSV header / columns
print(f"source_system;resource_type;resource_name;source_system_resource_id")
columns = ["Should_be_imported","source_system","resource_type","resource_name","source_system_resource_id"]
data = []

for source_file_name in source_files:
    source_file_path = os.path.join(config_directory, source_file_name)
    with open(source_file_path, 'r') as file:
        file_content = file.read()
        try:
            resources_dict = hcl2.loads(file_content)["resource"]
        except KeyError:
            if debug_mode:
                print(f"Warning: No 'resource' key found in {source_file_name}. Skipping this file.")
            continue

    for resource_dict in resources_dict:
        for terraform_resource_type, values in resource_dict.items():
            if terraform_resource_type in terraform_resource_type_skip_list:
                continue

            resource_name_key = terraform_resource_type_mapping.get(terraform_resource_type)
            if not resource_name_key:
                if debug_mode:
                    print(f"Warning: {terraform_resource_type} terraform_resource_type not found in terraform_resource_type_mapping. Working file: {source_file_name}")
                continue

            for terraform_resource_name, attributes in values.items():
                resource_name = attributes.get(resource_name_key, f"<no_{resource_name_key}_available>")
                print(f"terraform;{terraform_resource_type};{resource_name};{terraform_resource_name}")
                data.append(["","terraform",terraform_resource_type,resource_name,terraform_resource_name])


# COMMAND ----------

# create terraform sheet
df_terraform_sheet = pd.DataFrame(data=data, columns=columns)

# COMMAND ----------

# readme sheet
df_readme_sheet = pd.DataFrame([
    ["Assumptions:"],	
	["Users will no be imported."],
	["This report does not consider any user mapping, so, any user reference in files are related to Azure Databricks user names."],
	["Secrets must be imported directly into GCP secrets Manager and isn't covered by this process"],
	["The report does list deleted user files and objects, expecpt repos."],
	["Objects ACLs will NOT be imported."],
	["Azure Service Principals will not be imported."]
])

# COMMAND ----------

# create spreadsheet pages from ucx databases
df_ucx_tables_sheet = spark.sql(f"select '' as Should_be_imported,* from {ucx_database_name}.tables").toPandas()
df_ucx_mounts_sheet = spark.sql(f"select '' as Should_be_imported,* from {ucx_database_name}.mounts").toPandas()


# COMMAND ----------

# create the spreadsheet

try:
    os.mkdir(path=ws_objects_spreadsheet_folder)
except:
    pass

# Create a Pandas Excel writer using XlsxWriter as the engine
with pd.ExcelWriter(f"/tmp/{ws_objects_spreadsheet_filename}", engine='xlsxwriter') as writer:
    # Enable ZIP64 extensions
    writer.book.use_zip64()

    # Write each DataFrame to a different worksheet
    df_readme_sheet.to_excel(writer, sheet_name="README", index=False)
    df_terraform_sheet.to_excel(writer, sheet_name="Terraform", index=False)
    df_ucx_tables_sheet.to_excel(writer, sheet_name="UCXTables", index=False)
    df_ucx_mounts_sheet.to_excel(writer, sheet_name="UCXMounts", index=False)

try:
    shutil.move(f"/tmp/{ws_objects_spreadsheet_filename}", f"{ws_objects_spreadsheet_folder}/{ws_objects_spreadsheet_filename}")
except Exception as e:
    print(e)
