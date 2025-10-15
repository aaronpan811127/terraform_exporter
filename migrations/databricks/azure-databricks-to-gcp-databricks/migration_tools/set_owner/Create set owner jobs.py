# Databricks notebook source
import requests
import json
import time

# COMMAND ----------

dbutils.widgets.removeAll()
dbutils.widgets.text("notebook_path", "", "notebook_path")
dbutils.widgets.text("host_gcp", "", "host_gcp")
dbutils.widgets.text("token_gcp", "", "token_gcp")
dbutils.widgets.text("host_azure", "", "host_azure")
dbutils.widgets.text("token_azure", "", "token_azure")
dbutils.widgets.text("set_owner_map_table_location", "", "set_owner_map_table_location")

# COMMAND ----------

notebook_path = dbutils.widgets.get("notebook_path")
host_gcp = dbutils.widgets.get("host_gcp")
token_gcp = dbutils.widgets.get("token_gcp")
host_azure = dbutils.widgets.get("host_azure")
token_azure = dbutils.widgets.get("token_azure")
set_owner_map_table_location = dbutils.widgets.get("set_owner_map_table_location")

# COMMAND ----------

# MAGIC %run ../sams_club/utils/generate-comparison_tool-src-table

# COMMAND ----------

# MAGIC %run ./create-map-objects-table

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
