# Databricks notebook source
# MAGIC %md
# MAGIC ## Imports

# COMMAND ----------

import requests
import time
import json
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql.functions import col

# COMMAND ----------

# MAGIC %md
# MAGIC ## Import util

# COMMAND ----------

# MAGIC %run ../utils/util

# COMMAND ----------

# MAGIC %md
# MAGIC ## Widgets

# COMMAND ----------

dbutils.widgets.dropdown("resend_command_time", "2", ["1", "2", '3', "4", "5", "6", "7", "8", "9", "10"], "Resend command time (minutes)")
dbutils.widgets.dropdown("cluster_start_time", "6", ["2", "4", '6', "8", "10", "12", "14", "16", "18", "20"], "Cluster start time (minutes)")

# COMMAND ----------

# MAGIC %md
# MAGIC ##Variables

# COMMAND ----------


resend_command_time = int(dbutils.widgets.get("resend_command_time")) * 60
cluster_start_time = int(dbutils.widgets.get("cluster_start_time")) * 60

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
    "node_type_id": "Standard_DS3_v2",
    "driver_node_type_id": "Standard_DS3_v2",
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

dfBootstrap = getBootstrapDataFrame()
display(dfBootstrap)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create cluster function

# COMMAND ----------

def create_clusters(df):
    list = []
    for item in df.collect():
        workspace_url = item['workspace_url']
        token = item['token']
        uc_database = item['uc_database']
        headers = {
            'Authorization': f'Bearer {token}',
            'Content-Type': 'application/json'
        }

        df_dict = {}
        df_dict["workspace_url"] = workspace_url
        df_dict["token"] = token
        df_dict["uc_database"] = uc_database
        try:
            cluster_id = requests.post(f'{workspace_url}/api/2.0/clusters/create', headers=headers, json=cluster_conf).json()['cluster_id']
            df_dict["cluster_id"] = cluster_id
        except:
            df_dict["cluster_id"] = None

        list.append(df_dict)

    return list

# COMMAND ----------

# MAGIC %md
# MAGIC ##Check cluster status

# COMMAND ----------

def check_clusters_status(df):
    list = []
    df_list = df.collect()

    all_ready = False
    while(all_ready == False):
        all_ready = True
        for item in df_list:
            workspace_url = item['workspace_url']
            token = item['token']
            cluster_id = item['cluster_id']
            uc_database = item['uc_database']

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
            df_dict["uc_database"] = uc_database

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
            except:
                df_dict["status"] = None
                
            list.append(df_dict)

    return list

# COMMAND ----------

# MAGIC %md
# MAGIC #Send command function

# COMMAND ----------

def send_commands(df):
    list = []
    df_list = df.collect()
    for item in df_list:
        workspace_url = item['workspace_url']
        token = item['token']
        cluster_id = item['cluster_id']
        uc_database = item['uc_database']

        code = f"""mouts_points = spark.sql("select * from {uc_database}.mounts").collect()\n"""
        code = code + """for mp in mouts_points:
    print('{' + f'"name": "{mp["name"]}"'  + ',' f'"source": "{mp["source"]}"' + '}')
    """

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
        df_dict["uc_database"] = uc_database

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

def get_commands_result(df):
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
                result = "[" + results["results"]["data"] + "]"
                result = result.replace("\n", ",")
                df_dict["results"] = json.loads(result)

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

# MAGIC %md
# MAGIC ##Code execution

# COMMAND ----------

# create clusters (single node) in all workspaces
result_clusters = create_clusters(dfBootstrap)
df_clusters = spark.createDataFrame(result_clusters)
display(df_clusters.select("workspace_url", "cluster_id"))

# COMMAND ----------

#check clusters status
df_clusters = df_clusters.filter("cluster_id IS NOT NULL")
clusters_status_result = check_clusters_status(df_clusters)
df_active_clusters = spark.createDataFrame(clusters_status_result)
display(df_active_clusters)

# COMMAND ----------

#send commands for all workspaces
df_active_clusters = df_active_clusters.filter("status = 'RUNNING'")
result_send_command = send_commands(df_active_clusters)
df_send_command = spark.createDataFrame(result_send_command)
display(df_send_command)

# COMMAND ----------


#get commands results and show DataFrame with the results
df_send_command = df_send_command.filter("command_id IS NOT NULL") 
result_get_commands = get_commands_result(df_send_command)
df_get_commands = spark.createDataFrame(result_get_commands)
display(df_get_commands.select("workspace_url", "results"))

#delete clusters created
delete_clusters(df_clusters)
