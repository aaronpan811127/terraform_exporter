# Databricks notebook source
pip install Office365-REST-Python-Client openpyxl

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %run ./00-config

# COMMAND ----------

# Skip this notebook when requested
if pipeline_config["convert_user_id_to_email"] == False: 
    dbutils.notebook.exit("pipeline_config['convert_user_id_to_email'] is set to False. Skipping User Mapping")

# COMMAND ----------

import msal
import requests
import os
import glob
import json
import pandas as pd

# COMMAND ----------

# Remember, azure_ad_app_registration_secret_scope and azure_ad_app_registration_secret_name must be configured if pipeline_config["convert_user_id_to_email_method"] equals to Azure_AD

# COMMAND ----------

# Azure AD integration
def _azure_ad_users(tenant_id, client_id, client_secret):
    # Initialize the MSAL client
    authority = f"https://login.microsoftonline.com/{tenant_id}"
    app = msal.ConfidentialClientApplication(
        client_id=client_id,
        client_credential=client_secret,
        authority=authority
    )

    # Acquire an access token for the Microsoft Graph API
    scopes = ["https://graph.microsoft.com/.default"]
    token_response = app.acquire_token_for_client(scopes)
    access_token = token_response.get("access_token")

    # Set up the headers for the Microsoft Graph API request
    headers = {
        "Authorization": f"Bearer {access_token}",
        "Content-Type": "application/json"
    }

    # Send a request to the Microsoft Graph API to list all users
    graph_endpoint = "https://graph.microsoft.com/v1.0/users"
    response = requests.get(graph_endpoint, headers=headers)

    user_data = {}
    # Check if the request was successful
    if response.status_code == 200:
        users = response.json().get("value")
        for user in users:
            user_data[user.get("userPrincipalName").lower()] = user.get("mail").lower()
    else:
        print(f"Error: {response.status_code} - {response.text}")
    return user_data

# COMMAND ----------

# Spreadsheet integration. It can be either a Excel or a CSV file.

def _spreadsheet_users(full_filename_location):
    user_data = {}
    if full_filename_location.endswith(".csv"):
        df =  pd.read_csv(full_filename_location, dtype=str)
    elif full_filename_location.endswith(".xlsx") or full_filename_location.endswith(".xls"):
        # Use the specified sheet name for Excel files, forcing all columns to be strings
        df = pd.read_excel(full_filename_location, dtype=str)
        # df = pd.read_excel(full_filename_location, sheet_name=sheet_name, dtype=str)
    else:
        raise ValueError("Unsupported file type. Only .csv, .xlsx, and .xls are supported.")
    
    user_data_tmp = df.to_dict(orient="records")
    for i in user_data_tmp:
        user_data[i["userPrincipalName"]] = i["mail"]
    
    return user_data

# COMMAND ----------

# get user_data to perform the mapping users action
user_data = {}
if pipeline_config["convert_user_id_to_email_method"] == "Azure_AD":
    secret = json.loads(dbutils.secrets.get(azure_ad_app_registration_secret_scope, azure_ad_app_registration_secret_name))
    tenant_id = secret["tenant_id"]
    client_id = secret["client_id"]
    client_secret = secret["client_secret"]
    user_data = _azure_ad_users(tenant_id, client_id, client_secret)

elif pipeline_config["convert_user_id_to_email_method"] == "Spreadsheet":
    user_data = _spreadsheet_users(pipeline_config["convert_user_id_to_email_spreadsheet"])
else:
    raise("There is no users to map. Please check pipeline_config['convert_user_id_to_email_method']")
    

# COMMAND ----------

# Define the directory to search
base_dir = terraform_filtered_resources_folder

# Function to replace keys with values in file content
def replace_in_file(file_path, replacement_dict):
    with open(file_path, 'r') as file:
        content = file.read()
    for key, value in replacement_dict.items():
        content = content.replace(key, value)
    with open(file_path, 'w') as file:
        file.write(content)

# Function to rename directories
def rename_directories(base_dir, replacement_dict):
    for root, dirs, files in os.walk(base_dir, topdown=False):
        for dir_name in dirs:
            if dir_name in replacement_dict:
                old_dir_path = os.path.join(root, dir_name)
                new_dir_path = os.path.join(root, replacement_dict[dir_name])
                os.rename(old_dir_path, new_dir_path)

# COMMAND ----------

# Replace keys with values in files with specific extensions
for extension in ["*.tf.json", "*.tf"]:
    for file_path in glob.glob(os.path.join(base_dir, "**", extension), recursive=True):
        replace_in_file(file_path, user_data)

# Rename directories
rename_directories(base_dir, user_data)

# COMMAND ----------

#copy usermapping spreadsheet to ws_objects_spreadsheet_folder. This file will be transfered to the GCP WS
dbutils.fs.cp(pipeline_config["convert_user_id_to_email_spreadsheet"].replace("/dbfs","dbfs:"), ws_objects_spreadsheet_folder.replace("/dbfs","dbfs:"))
