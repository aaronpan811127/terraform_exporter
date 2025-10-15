# Databricks notebook source
pip install google-cloud google-cloud-secret-manager google-crc32c

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import requests
import json
import time

# COMMAND ----------

dbutils.widgets.removeAll()
dbutils.widgets.text("table_info", "", "table_info")
dbutils.widgets.text("notebook_path", "", "notebook_path")
dbutils.widgets.text("table_comparison_location", "", "table_comparison_location")
dbutils.widgets.dropdown("method", "fast", ["fast", "slow"], "method")

dbutils.widgets.text("checkpoint_migration_database", "checkpoint_migration_database")
dbutils.widgets.text("workspace", "", "workspace")
dbutils.widgets.text("workspace_url", "", "workspace_url")
dbutils.widgets.text("gcp_project_id", "", "gcp_project_id")
dbutils.widgets.text("gcp_workspace_secret_key", "", "gcp_workspace_secret_key")


# COMMAND ----------

table_info = dbutils.widgets.get("table_info")
notebook_path = dbutils.widgets.get("notebook_path")
table_comparison_location = dbutils.widgets.get("table_comparison_location")
method = dbutils.widgets.get("method")


#WS info
checkpoint_migration_database = dbutils.widgets.get("checkpoint_migration_database")
workspace = dbutils.widgets.get("workspace")
workspace_url = dbutils.widgets.get("workspace_url")

# GCP project in which to store secrets in Secret Manager.
gcp_project_id = dbutils.widgets.get("gcp_project_id")
gcp_workspace_secret_key = dbutils.widgets.get("gcp_workspace_secret_key")

# COMMAND ----------

# MAGIC %run ../util/generate-comparison_tool-src-table

# COMMAND ----------

df_src_tables_to_compare = src_tables_to_compare(checkpoint_migration_database, workspace, workspace_url, gcp_project_id, gcp_workspace_secret_key)

# COMMAND ----------

def send_jobrun(df, notebook_path, table_info, table_comparison_location, method):
    df_list = df.collect()
    for item in df_list:
        storage_account_name = item['storage_account_name']
        container_name = item['container_name']
        gcp_sas_token_secret_key = item['gcp_sas_token_secret_key']
        workspace_url = item['workspace_url']
        workspace = item['workspace']
        gcp_project_id = item['gcp_project_id']
        gcp_workspace_secret_key = item['gcp_workspace_secret_key']

        token = get_latest_secret(gcp_project_id, gcp_workspace_secret_key)

        headers = {
            'Authorization': f'Bearer {token}',
            'Content-Type': 'application/json'
        }

        # Endpoint job create
        jobs_create_endpoint = f"{workspace_url}/api/2.1/jobs/runs/submit"

        job_cluster_conf = cluster_conf.copy()  

        job_json = {
            "run_name": "Table Comparison",
            "tags": {
                "creation": "automated_job_creation"
            },
            "format": "MULTI_TASK",
            "tasks": [
                {
                    "task_key": f"table_comparison_{workspace}",
                    "description": "",
                    "notebook_task": {
                        "notebook_path": f"{notebook_path}",
                        "source": "WORKSPACE",
                        "base_parameters": {
                            "workspace": f"{workspace}",
                            "workspace_url": f"{workspace_url}",
                            "table_info": f"{table_info}",
                            "table_comparison_location": f"{table_comparison_location}",
                            "storage_account_name": f"{storage_account_name}",
                            "container_name": f"{container_name}",
                            "gcp_sas_token_secret_key": f"{gcp_sas_token_secret_key}",
                            "method": f"{method}",
                            "checkpoint_migration_database": checkpoint_migration_database,
                            "gcp_project_id": gcp_project_id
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

df_src_tables_to_compare.createOrReplaceTempView(table_info)

# COMMAND ----------

df = spark.sql(f"select distinct workspace, workspace_url, gcp_project_id, gcp_workspace_secret_key, storage_account_name, container_name, gcp_sas_token_secret_key from {table_info}")

# COMMAND ----------

send_jobrun(df, notebook_path, table_info, table_comparison_location, method)
