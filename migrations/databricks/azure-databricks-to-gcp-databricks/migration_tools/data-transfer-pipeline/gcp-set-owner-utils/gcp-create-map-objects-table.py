# Databricks notebook source
# MAGIC %pip install databricks-cli openpyxl Office365-REST-Python-Client

# COMMAND ----------

import pyspark.sql.functions as F
import pandas as pd
from databricks_cli.sdk import ApiClient
from databricks_cli.sdk import service
from pyspark.sql.types import StructType, StructField, StringType
import requests
import json
import msal

# COMMAND ----------

# MAGIC %run ../00-config

# COMMAND ----------

def _spreadsheet_users(full_filename_location):
    user_data = []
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
        user_data.append((i["userPrincipalName"],i["mail"]))
    
    return user_data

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

    user_data = []
    # Check if the request was successful
    if response.status_code == 200:
        users = response.json().get("value")
        for user in users:
            user_data.append((user.get("userPrincipalName").lower(),user.get("mail").lower()))
    else:
        print(f"Error: {response.status_code} - {response.text}")
    return user_data

# COMMAND ----------

def getUsersDataFrame():
    schema = StructType([StructField("azure_user", StringType(), True),
                         StructField("gcp_user", StringType(), True),
                    ])

    data = []
    user_mapping_spreadsheet_name = pipeline_config["convert_user_id_to_email_spreadsheet"].split("/")[-1]
    base_folder = ws_objects_spreadsheet_folder

    if pipeline_config["convert_user_id_to_email_method"] == "Azure_AD":
        secret = json.loads(dbutils.secrets.get(azure_ad_app_registration_secret_scope, azure_ad_app_registration_secret_name))
        tenant_id = secret["tenant_id"]
        client_id = secret["client_id"]
        client_secret = secret["client_secret"]
        data = _azure_ad_users(tenant_id, client_id, client_secret)

    elif pipeline_config["convert_user_id_to_email_method"] == "Spreadsheet":
        data = _spreadsheet_users(f"{base_folder}/{user_mapping_spreadsheet_name}")
    else:
        raise("There is no users to map. Please check pipeline_config['convert_user_id_to_email_method']")

    return spark.createDataFrame(data, schema)

# COMMAND ----------

def list_workspace_objects(workspace, path, objects):
    elements = workspace.list(path).get('objects')
    if elements is not None:
        for object in elements:
            objects.append(object)
            if object['object_type'] == 'DIRECTORY':
                list_workspace_objects(workspace, object['path'], objects)

# COMMAND ----------

def workspace_objects(host, token, cloud):
    client = ApiClient(host=host, token=token)
    workspace = service.WorkspaceService(client)
    objects = []
    list_workspace_objects(workspace, "/Workspace", objects)

    # Convert the list of dictionaries to a JSON string
    json_str = json.dumps(objects, indent=4)

    # Convert the JSON string to a Pandas DataFrame
    df = pd.read_json(json_str)

    # Create a Spark DataFrame from the Pandas DataFrame
    return (spark.createDataFrame(df).filter("object_type not in ('DIRECTORY', 'REPO')")
                                     .withColumn("owner",F.split(F.col("path"), "/")[3])
                                     .withColumn("owner", F.when(F.col("owner").contains("@"), F.col("owner")).otherwise(None))
                                     .select("object_type", "path", "object_id", "owner")
                                     .withColumnRenamed("object_type", f"{cloud}_object_type")
                                     .withColumnRenamed("path", f"{cloud}_path")
                                     .withColumnRenamed("object_id", f"{cloud}_object_id")
                                     .withColumnRenamed("owner", f"{cloud}_owner")
                                     )

# COMMAND ----------

def create_map_dataframe(host_gcp, token_gcp, host_azure, token_azure):

    df_azure = workspace_objects(host_azure, token_azure, "azure")
    df_users = getUsersDataFrame()
    df_azure = (df_azure.join(df_users, df_azure.azure_owner == df_users.azure_user)
                        .withColumn("infer_gcp_path", F.replace(F.col("azure_path"), F.col("azure_owner"), F.col("gcp_user"))))

    df_gpc = workspace_objects(host_gcp, token_gcp, "gcp")

    return (df_azure.join(df_gpc, df_azure.infer_gcp_path == df_gpc.gcp_path)
                    .select("gcp_object_type", "gcp_path", "gcp_owner")
                    .withColumnRenamed("gcp_object_type", "object_type")
                    .withColumnRenamed("gcp_path", "object_path")
                    .withColumnRenamed("gcp_owner", "username"))

