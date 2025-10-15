# Databricks notebook source
import requests
import base64
import json
import os
import pexpect
from concurrent.futures import ThreadPoolExecutor, as_completed

# COMMAND ----------

dbutils.widgets.removeAll()
dbutils.widgets.text("workspace_url", "", "workspace_url")
dbutils.widgets.text("username", "", "username")
dbutils.widgets.text("set_owner_map_table_location", "", "set_owner_map_table_location")

# COMMAND ----------

workspace_url = dbutils.widgets.get("workspace_url")
username = dbutils.widgets.get("username")
set_owner_map_table_location = dbutils.widgets.get("set_owner_map_table_location")

num_executors = len(spark.sparkContext._jsc.sc().statusTracker().getExecutorInfos())

# COMMAND ----------

# MAGIC %run ./gcp-create-map-objects-table

# COMMAND ----------

def get_permissions(DATABRICKS_HOST, headers, object_type, object_id):
    #API endpoint
    api_endpoint = f"/api/2.0/permissions/{object_type}/{object_id}"
    url = DATABRICKS_HOST + api_endpoint

    # Make the GET request
    return requests.get(url, headers=headers)

# COMMAND ----------

def export_object(DATABRICKS_HOST, headers, OBJECT_PATH):
    # Prepare the payload
    payload = json.dumps({
        "path": OBJECT_PATH,
        "format": "SOURCE"  # or "JUPYTER" for Jupyter format
    })

    #API endpoint
    api_endpoint = "/api/2.0/workspace/export"
    url = DATABRICKS_HOST + api_endpoint

    # Make the GET request
    return requests.get(url, headers=headers, data=payload)

# COMMAND ----------

def delete_object(DATABRICKS_HOST, OBJECT_PATH, headers):
    #API endpoint
    api_endpoint = "/api/2.0/workspace/delete"
    url = DATABRICKS_HOST + api_endpoint

    delete = {"path": OBJECT_PATH, "recursive": False}

    return requests.post(url, headers=headers, data=json.dumps(delete))

# COMMAND ----------

def import_object(DATABRICKS_HOST, OBJECT_PATH, object_content_base64, file_type, headers):
    # The API endpoint for importing workspace objects
    api_endpoint = "/api/2.0/workspace/import"
    url = DATABRICKS_HOST + api_endpoint

    # Prepare the data payload for the API request
    # Specify the content, path, format, and language according to your file

    data = {
        "content": object_content_base64,
        "path": OBJECT_PATH,
        "format": "AUTO",  # Use "SOURCE" for source files or "DBC" for Databricks object archives
        "overwrite": True  # Set to True to overwrite if the file already exists
    }

    if file_type != "":
        data |= {"language": file_type}  # Specify the language of the object or file
        data["format"] = "SOURCE"

    # Make the POST request to import the object or file
    return requests.post(url, headers=headers, data=json.dumps(data))

# COMMAND ----------

def get_object_status(DATABRICKS_HOST, OBJECT_PATH, headers):
    #API endpoint
    api_endpoint = "/api/2.0/workspace/get-status"
    url = DATABRICKS_HOST + api_endpoint

    object_params = {"path": OBJECT_PATH}

    # Make the GET request
    return requests.get(url, headers=headers, data=json.dumps(object_params))

# COMMAND ----------

def set_permissions(DATABRICKS_HOST, object_type, new_object_id, new_access_control_list, headers):
    #API endpoint
    api_endpoint = f"/api/2.0/permissions/{object_type}/{new_object_id}"
    url = DATABRICKS_HOST + api_endpoint

    permissions = {"access_control_list": new_access_control_list}

    # Make the POST request
    response = requests.put(url, headers=headers, data=json.dumps(permissions))

# COMMAND ----------

def set_others_workspace_objects(DATABRICKS_HOST, object_type, object_id, username, headers):
    #API endpoint
    api_endpoint = f"/api/2.0/preview/sql/permissions/{object_type}/{object_id}/transfer"
    url = DATABRICKS_HOST + api_endpoint

    permissions = {"new_owner": username}

    return requests.post(url, headers=headers, data=json.dumps(permissions))

# COMMAND ----------

def execute_command(workspace_url: str, username: str, object_type: str, object_path: str):

    # Your Databricks host and token
    DATABRICKS_HOST = workspace_url

    DATABRICKS_TOKEN = dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiToken().getOrElse(None)
  
    # The path to the object you want to export
    OBJECT_PATH = object_path

    object_id = ""
    
    # Prepare the headers
    headers = {
        "Authorization": f"Bearer {DATABRICKS_TOKEN}",
        "Content-Type": "application/json"
    }

    if object_type in ["FILE", "NOTEBOOK"]:

        if object_type == "NOTEBOOK":
            object_type = "notebooks"
        else:
            object_type = "files"

        response = get_object_status(DATABRICKS_HOST, OBJECT_PATH, headers)
        if response.status_code == 200:
            print("new_object_id clone ok.")
            object_id = response.json()["object_id"]
            response = get_permissions(DATABRICKS_HOST, headers, object_type, object_id)

        if response.status_code == 200:
            access_control_list = response.json()["access_control_list"]

            new_access_control_list = []

            #create a access control list
            for item in access_control_list:
                df_dict = {}
                try:
                    df_dict["user_name"] = item["user_name"]
                    df_dict["display_name"] = item["display_name"]
                except:
                    df_dict["group_name"] = item["group_name"]

                df_dict["permission_level"] = item["all_permissions"][0]["permission_level"]
                df_dict["inherited"] = item["all_permissions"][0]["inherited"]
                try:
                    df_dict["inherited_from_object"] = item["all_permissions"][0]["inherited_from_object"]
                except:
                    print("")

                new_access_control_list.append(df_dict)

            response = export_object(DATABRICKS_HOST, headers, OBJECT_PATH)

            # Check if the request was successful
            if response.status_code == 200:
                # Decode the content from base64
                object_content_base64 = response.json()['content']
                object_content = base64.b64decode(object_content_base64).decode('utf-8')
                file_type = str(response.json()['file_type']).upper()

                if file_type == "PY":
                    file_type = "PYTHON"

                NEW_OBJECT_PATH = OBJECT_PATH + "_old"
                
                response = import_object(DATABRICKS_HOST, NEW_OBJECT_PATH, object_content_base64, file_type, headers)

                # Check the response
                if response.status_code == 200:
                    print("object clone imported successfully.")
                    response = get_object_status(DATABRICKS_HOST, NEW_OBJECT_PATH, headers)
                    if response.status_code == 200:
                        print("new_object_id clone ok.")
                        new_object_id = response.json()["object_id"]
                            
                        set_permissions(DATABRICKS_HOST, object_type, new_object_id, new_access_control_list, headers)
                        if response.status_code == 200:
                            print("Permissions clone ok.")
                        else:
                            print(f"Failed to set permissions object clone. Status code: {response.status_code}, Message: {response.text}") 
                    else:
                        print(f"Failed to get object_id clone. Status code: {response.status_code}, Message: {response.text}") 
                else:
                    print(f"Failed to import object clone. Status code: {response.status_code}, Message: {response.text}")

                if response.status_code == 200:
                    print("create clone successfully!")

                    delete_object(DATABRICKS_HOST, OBJECT_PATH, headers)
                    if response.status_code == 200:
                        print("Delete source object successfully.")
                        response = import_object(DATABRICKS_HOST, OBJECT_PATH, object_content_base64, file_type, headers)

                        # Check the response
                        if response.status_code == 200:
                            print("object imported successfully.")

                            response = get_object_status(DATABRICKS_HOST, OBJECT_PATH, headers)
                            if response.status_code == 200:
                                print("new_object_id ok.")
                                new_object_id = response.json()["object_id"]
                                    
                                set_permissions(DATABRICKS_HOST, object_type, new_object_id, new_access_control_list, headers)
                                if response.status_code == 200:
                                    print("Permissions ok.")
                                else:
                                    print(f"Failed to set permissions object. Status code: {response.status_code}, Message: {response.text}") 
                            else:
                                print(f"Failed to get object_id. Status code: {response.status_code}, Message: {response.text}") 
                        else:
                            print(f"Failed to import object. Status code: {response.status_code}, Message: {response.text}")

                        response = delete_object(DATABRICKS_HOST, NEW_OBJECT_PATH, headers)
                        if response.status_code == 200:
                            print("Delete clone successfully.")
                        else:
                            print("Failed to delete clone:", response.text)  
                    else:
                        print("Failed to delete source object:", response.text)     
                else:
                    print("Failed to create clone:", response.text)   
            else:
                print("Failed to export object:", response.text)
        else:
            print("Failed to get  info:", response.text)
    else:

        response = set_others_workspace_objects(DATABRICKS_HOST, object_type, object_id, username, headers)
        if response.status_code == 200:
            print("Permissions ok.")
        else:
            print(f"Failed to set permissions object. Status code: {response.status_code}, Message: {response.text}") 

# COMMAND ----------

df_info = spark.read.load(set_owner_map_table_location).filter(f"username = '{username}'")
display(df_info)

# COMMAND ----------

# Create a thread pool and execute the SQL commands
with ThreadPoolExecutor(max_workers=num_executors) as executor:
    # Submit all SQL commands to the executor
    future_to_command_info = {executor.submit(execute_command, workspace_url, list_info['username'], list_info['object_type'], list_info['object_path']): list_info for list_info in df_info.collect()}    
