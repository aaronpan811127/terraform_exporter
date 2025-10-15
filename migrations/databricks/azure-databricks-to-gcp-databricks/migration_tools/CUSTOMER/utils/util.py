# Databricks notebook source
from pyspark.sql.types import StructType, StructField, StringType
import requests
import json
import time

# COMMAND ----------

# MAGIC %md
# MAGIC ##Variables

# COMMAND ----------

cluster_conf = {
    "num_workers": 0,
    "cluster_name": "single-node-cluster-list-tables",
    "spark_version": "13.3.x-scala2.12",
    "spark_conf": {
        "spark.databricks.cluster.profile": "singleNode",
        "spark.master": "local[*, 4]"
    },
    "azure_attributes": {
        "first_on_demand": 1,
        "availability": "ON_DEMAND_AZURE",
        "spot_bid_max_price": -1
    },
    "node_type_id": "Standard_DS4_v2",
    "driver_node_type_id": "Standard_DS4_v2",
    "ssh_public_keys": [],
    "custom_tags": {
        "ResourceClass": "SingleNode"
    },
    "spark_env_vars": {},
    "autotermination_minutes": 20,
    "enable_elastic_disk": "true",
    "init_scripts": [],
    "enable_local_disk_encryption": "false",
    "data_security_mode": "NONE",
    "runtime_engine": "STANDARD",
}

# COMMAND ----------

# MAGIC %md
# MAGIC ##Workspaces to analyze

# COMMAND ----------

def getBootstrapDataFrame():
    schema = StructType([StructField("workspace_name", StringType(), True),
                     StructField("workspace_url", StringType(), True),
                     StructField("token", StringType(), True),
                     StructField("uc_database", StringType(), True),
                    ])

    data = [
            ("WORKSPACE_1",
            "https://CUSTOMER.azuredatabricks.net", "TOKEN",
            "uc_ws_1")
        ]

    return spark.createDataFrame(data, schema)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create cluster function

# COMMAND ----------

def create_clusters(df, cluster_conf):
    list = []
    for item in df.collect():
        workspace_url = item['workspace_url']
        token = item['token']
        headers = {
            'Authorization': f'Bearer {token}',
            'Content-Type': 'application/json'
        }

        df_dict = {}
        df_dict["workspace_url"] = workspace_url
        df_dict["token"] = token
        try:
            cluster_id = requests.post(f'{workspace_url}/api/2.0/clusters/create', headers=headers, json=cluster_conf).json()['cluster_id']
            df_dict["cluster_id"] = cluster_id
        except Exception as e:
            print(str(e))
            df_dict["cluster_id"] = None

        list.append(df_dict)

    return list

# COMMAND ----------

# MAGIC %md
# MAGIC ##Check cluster status

# COMMAND ----------

def check_clusters_status(df, cluster_start_time):
    list = []
    df_list = df.collect()

    all_ready = False
    while(all_ready == False):
        all_ready = True
        for item in df_list:
            workspace_url = item['workspace_url']
            token = item['token']
            cluster_id = item['cluster_id']

            headers = {
                'Authorization': f'Bearer {token}',
                'Content-Type': 'application/json'
            }

            body = {
                "cluster_id": cluster_id,
            }

            df_dict = {}
            df_dict["workspace_url"] = workspace_url
            df_dict["token"] = token
            df_dict["cluster_id"] = cluster_id

            try:
                status = requests.post(f'{workspace_url}/api/2.0/clusters/get', headers=headers, json=body).json()['state']

                if status == 'PENDING':
                    print(f"Waiting for cluster {cluster_id} is ready in workspace {workspace_url}!")
                    #wait some minutes to start the clusters
                    time.sleep(cluster_start_time)
                    all_ready = False
                    list.clear()
                    break

                df_dict["status"] = status
            except Exception as e:
                print(str(e))
                df_dict["status"] = None
                
            list.append(df_dict)

    return list

# COMMAND ----------

# MAGIC %md
# MAGIC #Send command function

# COMMAND ----------

def send_commands(df, code):
    list = []
    df_list = df.collect()
    for item in df_list:
        workspace_url = item['workspace_url']
        token = item['token']
        cluster_id = item['cluster_id']

        headers = {
            'Authorization': f'Bearer {token}',
            'Content-Type': 'application/json'
        }

        body = {
            "language": "python",
            "clusterId": cluster_id,
        }

        df_dict = {}
        df_dict["workspace_url"] = workspace_url
        df_dict["token"] = token
        df_dict["cluster_id"] = cluster_id

        try:
            context_id = requests.post(f"{workspace_url}/api/1.2/contexts/create", headers=headers, json=body).json()['id']
            df_dict["context_id"] = context_id
            body = {
                "language": "python",
                "clusterId": cluster_id,
                "contextId": context_id,
                "command": code  # Replace 'code' with the actual Spark code to submit
            }

            try:
                command_id = requests.post(f'{workspace_url}/api/1.2/commands/execute', headers=headers, json=body).json()['id']
                df_dict["command_id"] = command_id
            except:
                df_dict["command_id"] = None

        except:
            df_dict["context_id"] = None
            df_dict["command_id"] = None

        list.append(df_dict)

    return list

# COMMAND ----------

# MAGIC %md
# MAGIC ##Get command result function

# COMMAND ----------

def get_commands_result(df, resend_command_time):
    list = []
    workspaces_filter = []

    while True:
        df_list = []
        if len(workspaces_filter) == 0:
            df_list = df.collect()
        else:
            df_list = df.filter(~col("workspace_url").isin(workspaces_filter)).collect()

        if len(df_list) == 0:
            break

        time.sleep(resend_command_time)

        for item in df_list:
            workspace_url = item['workspace_url']
            token = item['token']
            cluster_id = item['cluster_id']
            context_id = item['context_id']
            command_id = item['command_id']

            headers = {
                'Authorization': f'Bearer {token}',
                'Content-Type': 'application/json'
            }    

            body = { 
                "clusterId": cluster_id,
                "contextId": context_id,
                "commandId": command_id
            }

            results = requests.get(f'{workspace_url}/api/1.2/commands/status', headers=headers, params=body).json()

            if results['status'] == 'Finished':
                df_dict = {}
                df_dict["workspace_url"] = workspace_url
                df_dict["results"] = results["results"]["data"].split()

                workspaces_filter.append(workspace_url)
                list.append(df_dict)
            else:
                print(f"Waiting for command execution in workspace {workspace_url}!")

    return list

# COMMAND ----------

# MAGIC %md
# MAGIC ## Delete clusters function

# COMMAND ----------

def delete_clusters(df):
    for item in df.collect():
        workspace_url = item['workspace_url']
        token = item['token']
        cluster_id = item['cluster_id']
        headers = {
            'Authorization': f'Bearer {token}',
            'Content-Type': 'application/json'
        }

        body = { 
                "cluster_id": cluster_id
        }

        requests.post(f'{workspace_url}/api/2.0/clusters/permanent-delete', headers=headers, json=body).json()

# COMMAND ----------

def send_jobrun(df, script_path):
    df_list = df.collect()
    for item in df_list:
        workspace_url = item['workspace_url']
        token = item['token']

        headers = {
            'Authorization': f'Bearer {token}',
            'Content-Type': 'application/json'
        }

        # Endpoint job create
        jobs_create_endpoint = f"{workspace_url}/api/2.1/jobs/create"

        job_cluster_conf = cluster_conf.copy()  
        job_cluster_conf.pop("cluster_name")  
        job_cluster_conf.pop("autotermination_minutes")  

        job_json = {
            "name": "Update UCX Tables",
            "tags": {
                "creation": "automated_job_creation"
            },
            "tasks": [
                {
                    "task_key": "update_ucx_tables",
                    "description": "",
                    "job_cluster_key": "update_ucx_tables_cluster", 
                    "spark_python_task": {
                        "python_file": f"{script_path}"
                    },
                    "timeout_seconds": 86400,
                    "max_retries": 1,
                    "min_retry_interval_millis": 2000,
                    "retry_on_timeout": "false"
                }
            ],
            "job_clusters": [
                {
                    "job_cluster_key": "update_ucx_tables_cluster", 
                    "new_cluster": job_cluster_conf  # Use the updated job_cluster_conf variable
                }
            ],
            "timeout_seconds": 86400,
            "format": "SINGLE_TASK"
        }

        print(job_json)

        response = requests.post(jobs_create_endpoint, headers=headers, data=json.dumps(job_json))

        job_id = ""
        if response.status_code == 200:
            job_id = response.json()['job_id']
            print(f"Job created. ID: {job_id}")
        else:
            print(f"Job create failed for workspace: {workspace_url}. Status code: {response.status_code}")
            print("Message:", response.text)

        run_details = {
            "job_id": job_id
        }

        # Endpoint job run
        jobs_run_endpoint = f"{workspace_url}/api/2.1/jobs/run-now"

        response = requests.post(jobs_run_endpoint, headers=headers, data=json.dumps(run_details))

        if response.status_code == 200:
            run_id = response.json()['run_id']
            print(f"Job run success. ID: {run_id} for workspace: {workspace_url}")
        else:
            print(f"Jobrun failed for workspace: {workspace_url}. Status code: {response.status_code}")
            print("Message:", response.text)

# COMMAND ----------

def send_jobrun(df, script_update_path, script_export_path):
    df_list = df.collect()
    for item in df_list:
        workspace_url = item['workspace_url']
        token = item['token']

        headers = {
            'Authorization': f'Bearer {token}',
            'Content-Type': 'application/json'
        }

        # Endpoint job create
        jobs_create_endpoint = f"{workspace_url}/api/2.1/jobs/runs/submit"

        job_cluster_conf = cluster_conf.copy()  
        job_cluster_conf.pop("cluster_name")  
        job_cluster_conf.pop("autotermination_minutes")  

        job_json = {
            "run_name": "Update UCX Tables",
            "tags": {
                "creation": "automated_job_creation"
            },
            "tasks": [
                {
                    "task_key": "update_ucx_tables",
                    "description": "",
                    "spark_python_task": {
                        "python_file": f"{script_update_path}"
                    },
                    "timeout_seconds": 86400,
                    "max_retries": 1,
                    "min_retry_interval_millis": 2000,
                    "retry_on_timeout": "false",
                     "new_cluster": job_cluster_conf
                },
                {
                    "task_key": "export_ucx_tables",
                    "description": "",
                    "spark_python_task": {
                        "python_file": f"{script_export_path}"
                    },
                    "timeout_seconds": 86400,
                    "max_retries": 1,
                    "min_retry_interval_millis": 2000,
                    "retry_on_timeout": "false",
                    "depends_on": [
                        {"task_key": "update_ucx_tables"}
                    ],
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
