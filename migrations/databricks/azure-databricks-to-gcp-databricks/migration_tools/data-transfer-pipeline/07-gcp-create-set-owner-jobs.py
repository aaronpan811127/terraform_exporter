# Databricks notebook source
# MAGIC %run ./00-utils-gcp-secrets-manager

# COMMAND ----------

import requests
import json
import time

# COMMAND ----------

# MAGIC %run ./00-config

# COMMAND ----------

# Dynamic config
context_json = dbutils.entry_point.getDbutils().notebook().getContext().toJson()

# Parse the JSON string
context = json.loads(context_json)

# Get temporary token
databricks_token = context["extraContext"]["api_token"]

# COMMAND ----------

# Notebook Config

current_notebook_full_path = json.loads(dbutils.notebook.entry_point.getDbutils().notebook().getContext().toJson())['extraContext']['notebook_path']
current_notebook_folder = current_notebook_full_path[0:current_notebook_full_path.rfind("/")]

notebook_path = f"{current_notebook_folder}/gcp-set-owner-utils/gcp-set-object-owner"

host_azure = pipeline_config["source_workspace_url"].rstrip('/')
token_azure = gcp_get_latest_secret(gcp_project_id, pipeline_config["source_workspace_pat_gcp_secrets_manager_name"])

host_gcp = pipeline_config["target_workspace_url"].rstrip('/')
# token_gcp = gcp_get_latest_secret(gcp_project_id, pipeline_config["target_workspace_pat_gcp_secrets_manager_name"])
token_gcp = databricks_token

set_owner_map_table_location = f"{gcp_target_bucket}/{container_name}/set_owner_map_table"

# COMMAND ----------

#to delete
notebook_path

# COMMAND ----------

# MAGIC %run ./gcp-set-owner-utils/gcp-generate-comparison_tool-src-table 

# COMMAND ----------

# MAGIC %run ./gcp-set-owner-utils/gcp-create-map-objects-table

# COMMAND ----------

def send_jobrun(df, notebook_path, workspace_url, workspace_token, set_owner_map_table_location):
    df_list = df.collect()
    for item in df_list:
        username = item['username']

        headers = {
            'Authorization': f'Bearer {workspace_token}',
            'Content-Type': 'application/json'
        }

        # Endpoint job create
        jobs_create_endpoint = f"{workspace_url}/api/2.1/jobs/runs/submit"

        job_cluster_conf = cluster_conf.copy()  

        job_json = {
            "run_name": f"Set owner {username}",
            "run_as": {
                "user_name": username
            },
            "tags": {
                "creation": "automated_job_creation"
            },
            "format": "SINGLE_TASK",
            "tasks": 
            [
                {
                    "task_key": "set_owner",
                    "description": "",
                    "notebook_task": {
                        "notebook_path": f"{notebook_path}",
                        "source": "WORKSPACE",
                        "base_parameters": {
                            "workspace_url": f"{workspace_url}",
                            "username": f"{username}",
                            "set_owner_map_table_location": f"{set_owner_map_table_location}"
                        }
                    },
                    "timeout_seconds": 86400,
                    "max_retries": 1,
                    "min_retry_interval_millis": 2000,
                    "retry_on_timeout": "false",
                    "new_cluster": job_cluster_conf
                }
            ]
        }

        print(job_json)

        response = requests.post(jobs_create_endpoint, headers=headers, data=json.dumps(job_json))

        run_id = ""
        if response.status_code == 200:
            run_id = response.json()['run_id']
            print(f"Jobrun created. ID: {run_id}")
        else:
            print(f"Jobrun create failed for workspace: {workspace_url}. Status code: {response.status_code}")
            print("Message:", response.text)

# COMMAND ----------

df = create_map_dataframe(host_gcp, token_gcp, host_azure, token_azure)
df.write.format("delta").mode("overwrite").save(set_owner_map_table_location)

# COMMAND ----------

df = df.select("username").distinct()
send_jobrun(df, notebook_path, host_gcp, token_gcp, set_owner_map_table_location)
