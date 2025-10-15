# Databricks notebook source
import requests
import json
import pandas as pd
from datetime import datetime, timedelta
import pytz
import datetime
import pandas as pd
import urllib.parse
from pyspark.sql.functions import udf
from pyspark.sql.types import StringType
from pyspark.sql.types import *
from pyspark.sql.functions import *
import os
import time

# COMMAND ----------

# Azure
source_host = ""
source_token = ""

# AWS
destination_host = ""
destination_token = ""

# COMMAND ----------

source_name = ""
destination_name = ""

# COMMAND ----------

source_base_url = "https://"+source_host+"/api/2.0"
destination_base_url = "https://"+destination_host+"/api/2.0"

# COMMAND ----------

source_headers = {
    "Authorization": f"Bearer {source_token}",
    "Content-Type": "application/json"
}

destination_headers = {
    "Authorization": f"Bearer {destination_token}",
    "Content-Type": "application/json"
}

# COMMAND ----------

def list_workspace_contents(base_url,headers,base_path="/"):
    final_main_dict = {}
    temp_url = "/workspace/list"
    url = base_url+temp_url
    def fetch_contents(path):
        response = requests.get(url, headers=headers, params={"path": path})
        if response.status_code == 200:
            data = response.json()

            for obj in data.get("objects", []):

                print(f"Type: {obj['object_type']}, Path: {obj['path']}")

                if obj['object_type'] in final_main_dict:
                    final_main_dict[obj["object_type"]].append(obj["path"])
                else:
                    final_main_dict[obj["object_type"]] = [obj["path"]]

                if obj["object_type"] == "DIRECTORY":
                    fetch_contents(obj["path"])

                if obj["object_type"] == "REPO":
                    fetch_contents(obj["path"])

        elif response.status_code == 404:
            print(f"Path does not exist: {path}")

        else:
            print(f"Error: {response.status_code} - {response.text}")

    fetch_contents(base_path)

    return final_main_dict

# COMMAND ----------

# MAGIC %md 
# MAGIC ## Artifacts 
# MAGIC ##### NOTEBOOK: document that contains runnable code, visualizations, and explanatory text.
# MAGIC ##### DIRECTORY: directory
# MAGIC ##### LIBRARY: library
# MAGIC ##### FILE: file
# MAGIC ##### REPO: repository
# MAGIC ##### DASHBOARD: Lakeview dashboard

# COMMAND ----------

source_main_dict = list_workspace_contents(source_base_url, source_headers)

# COMMAND ----------

destination_main_dict = list_workspace_contents(destination_base_url, destination_headers)

# COMMAND ----------

print(len(source_main_dict))
print(len(destination_main_dict))

# COMMAND ----------

dict1 = source_main_dict
dict2 = destination_main_dict

# Prepare data for Spark DataFrame
data = []
for key in ["DIRECTORY", "NOTEBOOK", "DASHBOARD", "FILE", "REPO"]:
    values_dict1 = dict1.get(key, [])
    values_dict2 = dict2.get(key, [])
    
    for value in set(values_dict1 + values_dict2):
        exists_in_dict1 = value in values_dict1
        exists_in_dict2 = value in values_dict2
        exists_in_both = exists_in_dict1 and exists_in_dict2
        only_exists_in_dict1 = exists_in_dict1 and not exists_in_dict2
        only_exists_in_dict2 = exists_in_dict2 and not exists_in_dict1
        
        data.append((
            key, 
            value if exists_in_dict1 else None,
            value if exists_in_dict2 else None,
            only_exists_in_dict1,
            only_exists_in_dict2,
            exists_in_both
        ))

# Define schema
schema = StructType([
    StructField("Heading", StringType(), True),
    StructField(source_name, StringType(), True),
    StructField(destination_name, StringType(), True),
    StructField("only_exists_in_dict1", BooleanType(), True),
    StructField("only_exists_in_dict2", BooleanType(), True),
    StructField("exists_in_both", BooleanType(), True)
])

# Create DataFrame
df = spark.createDataFrame(data, schema=schema)

# Display the result
df.display()

final_metadata_df = df

# COMMAND ----------

df.where(
    """
    exists_in_both = false 
    and Heading in ('FILE',  "NOTEBOOK", "DASHBOARD", "DIRECTORY")
    and Ithaka not like '/Repos%'
    """
    ).display()

# COMMAND ----------

# MAGIC %md #### List Workflow

# COMMAND ----------

def get_json_based_on_the_job_id(base_url,headers,job_id):
    url = f"{base_url}/jobs/get"
    params = {"job_id": job_id}
    response = requests.get(url, headers=headers, params=params)
    if response.status_code == 200:
        return response.json()
    else:
        print(f"Failed to get job. Status code: {response.status_code}, Response: {response.text}")
        return None

# COMMAND ----------

def get_job_list_json_new(base_url,headers):
    posturl = f"{base_url}/jobs/list"
    params = {
    }

    all_jobs = []
    
    page_token = None
    has_next_page = True
    page_number = 0
    
    while has_next_page:

        if page_token:
            params["page_token"] = page_token

        response = requests.get(posturl, headers=headers, params=params)

        if response.status_code == 200:
            job_data = response.json()

            # Extend the all_jobs list with the jobs from the current page
            for temp_data in job_data["jobs"]:
                all_jobs.append(get_json_based_on_the_job_id(base_url,headers,temp_data["job_id"]))

            # Check if there is a next page
            page_token = job_data.get("next_page_token", None)
            if page_token:
                has_next_page = True
            else:
                has_next_page = False
            
        else:
            print(f"Request failed with status code: {response.status_code} ")
            print("Error:", response.json())
            break

        page_number = page_number + 1

        print(f"page_number : {page_number}")
        print(f"has_next_page : {has_next_page}")
        print(f"page_token : {page_token}")

    return all_jobs

# COMMAND ----------

def get_main_dict_from_json(base_url,headers):

    main_json = get_job_list_json_new(base_url,headers)

    final_dict = []

    for i in main_json:
        temp_dict = {}

        try:
            temp_dict["workflow_name"] = i["settings"]["name"]
        except:
            pass     

        try:
            # Node 1
            for j in range(len(i["settings"]["tasks"])):
                try:
                    temp_dict["node_type_id"] = i["settings"]["tasks"][j]["new_cluster"]["node_type_id"]
                    if trim(temp_dict["node_type_id"]) == "":
                        del temp_dict["node_type_id"]
                except:
                    pass     

                # Cluster Name
                try:
                    temp_dict["cluster_name"] = i["settings"]["tasks"][j]["task_key"]
                    if trim(temp_dict["cluster_name"]) == "":
                        del temp_dict["cluster_name"]
                except:
                    pass    

            try:
                for k in range(len(i["settings"]["job_clusters"])):
                    # Node 2
                    try:
                        if "node_type_id" not in temp_dict:
                            temp_dict["node_type_id"] = i["settings"]["job_clusters"][k]["new_cluster"]["node_type_id"]
                    except:
                        pass      

                    # Node 3
                    try:
                        temp_dict["driver_node_type_id"] = i["settings"]["job_clusters"][k]["driver_node_type_id"]
                    except:
                        pass
            except:
                pass
        except:
            pass
        
        final_dict.append(temp_dict)

    return final_dict

# COMMAND ----------

df1 = spark.createDataFrame(get_main_dict_from_json(source_base_url,source_headers)).select("workflow_name")
df2 = spark.createDataFrame(get_main_dict_from_json(destination_base_url,destination_headers)).select("workflow_name")

# COMMAND ----------

def get_comparision_df(df1,df2,artifact_column_name):
    df1 = df1.withColumnRenamed(f"{artifact_column_name}", f"df1_{artifact_column_name}")

    df2 = df2.withColumnRenamed(f"{artifact_column_name}", f"df2_{artifact_column_name}")

    # Perform a full outer join on the two DataFrames
    comparison_df = df1.join(
        df2,
        df1[f"df1_{artifact_column_name}"] == df2[f"df2_{artifact_column_name}"],
        "full_outer"
    )

    # Add columns to indicate the comparison results
    comparison_df = comparison_df.withColumn(
        "only_exists_in_dict1",
        when(col(f"df1_{artifact_column_name}").isNotNull() & col(f"df2_{artifact_column_name}").isNull(), lit(True)).otherwise(lit(False))
    ).withColumn(
        "only_exists_in_dict2",
        when(col(f"df2_{artifact_column_name}").isNotNull() & col(f"df1_{artifact_column_name}").isNull(), lit(True)).otherwise(lit(False))
    ).withColumn(
        "exists_in_both",
        when(col(f"df1_{artifact_column_name}").isNotNull() & col(f"df2_{artifact_column_name}").isNotNull(), lit(True)).otherwise(lit(False))
    )

    # Display the result
    return comparison_df.select(
        col(f"df1_{artifact_column_name}").alias(source_name),
        col(f"df2_{artifact_column_name}").alias(destination_name),
        col("only_exists_in_dict1"),
        col("only_exists_in_dict2"),
        col("exists_in_both")
    ).withColumn("Heading",lit(artifact_column_name))

# COMMAND ----------

artifact_name = "workflow_name"
final_workflow_df = get_comparision_df(df1,df2,artifact_name)

# COMMAND ----------

final_workflow_df.display()

# COMMAND ----------

# MAGIC %md ### List Tables

# COMMAND ----------

# source_base_url = "https://"+source_host+"/api/2.1"
# destination_base_url = "https://"+destination_host+"/api/2.1"

# COMMAND ----------

# def create_sql_warehouse(
#     base_url, 
#     headers, 
#     warehouse_name, 
#     cluster_size = "2X-Small",
#     min_num_clusters=1,
#     max_num_clusters=1
# ):
#     url = f"{base_url}/sql/warehouses"
#     payload = {
#         "name": warehouse_name,
#         "cluster_size": cluster_size,
#         "min_num_clusters":min_num_clusters,
#         "max_num_clusters":max_num_clusters
#     }

#     if max_num_clusters is not None:
#         payload["max_num_clusters"] = max_num_clusters

#     response = requests.post(url, headers=headers, params=payload)
    
#     if response.status_code == 200:
#         return response.json()
#     else:
#         print(f"Failed to create SQL warehouse. Status code: {response.status_code}, Response: {response.text}")
#         return response.json()

# COMMAND ----------

# def get_df_from_sql_statement(base_url, headers, warehouse_id, statement, catalog=None, schema=None, parameters=None):
#     url = f"{base_url}/sql/statements/"
#     payload = {
#         "statement": statement,
#         "warehouse_id": warehouse_id
#     }
    
#     if catalog:
#         payload["catalog"] = catalog
#     if schema:
#         payload["schema"] = schema
#     if parameters:
#         payload["parameters"] = parameters
    
#     response = requests.post(url, headers=headers, json=payload)
    
#     if response.status_code == 200:
#         response_json = response.json()
#         statement_id = response_json.get("statement_id")
#         print(f"SQL statement execution initiated. Statement ID: {statement_id}")
        
#         poll_url = f"{base_url}/sql/statements/{statement_id}"
#         while True:
#             poll_response = requests.get(poll_url, headers=headers)
#             poll_data = poll_response.json()
#             status = poll_data.get("status")
#             print(status)
#             if status["state"] in ["SUCCEEDED", "FAILED", "CANCELED"]:
#                 print(f"Execution completed with status: {status}")
#                 if status["state"] == "SUCCEEDED":
#                     columns = [col['name'] for col in poll_data['manifest']['schema']['columns']]
#                     try:
#                         data = [tuple(row) for row in poll_data['result']['data_array']]
#                     except:
#                         data = []
                                        
#                     # Define the schema explicitly
#                     schema = StructType([StructField(col, StringType(), True) for col in columns])
                    
#                     df_spark = spark.createDataFrame(data, schema=schema)
#                     return df_spark
#                 else:
#                     return None
            
#             print(f"Execution status: {status}, polling again...")
#             time.sleep(2)
#     else:
#         print(f"Failed to execute SQL statement.")
#         print(f"Status code: {response.status_code}")
#         print(f"Response: {response.text}")
#         return None

# COMMAND ----------

# def list_sql_warehouses(host, headers):
#     url = f"https://{host}/api/2.0/sql/warehouses"
#     params = {}
#     response = requests.get(url, headers=headers, params=params)
    
#     if response.status_code == 200:
#         return response.json()
#     else:
#         print(f"Failed to list SQL warehouses. Status code: {response.status_code}, Response: {response.text}")
#         return None

# COMMAND ----------

# def get_table_metadata(database_name, table_name,base_url,headers, wh_json):

#     sql_statement = f"DESCRIBE EXTENDED {database_name}.{table_name}"
#     details = get_df_from_sql_statement(
#         base_url=base_url,
#         headers=headers,
#         warehouse_id=wh_json["id"],
#         statement=sql_statement
#     ).collect()

#     sql_statement = f"DESCRIBE {database_name}.{table_name}"
#     schema = get_df_from_sql_statement(
#         base_url=base_url,
#         headers=headers,
#         warehouse_id=wh_json["id"],
#         statement=sql_statement
#     ).collect()

#     metadata = {
#         "database": database_name,
#         "table": table_name,
#         "schema": [{"column": col[0], "type": col[1]} for col in schema],
#         "details": {row[0]: row[1] for row in details if row[0]},
#     }
#     return metadata

# COMMAND ----------

# def main_function_for_full_table_names_old(host,headers,warehouse_name):
#     base_url = "https://"+host+"/api/2.0"

#     wh_json = {}
#     main_wh_exists = False
#     warehouse_dict = {
#         i["name"]: i["id"] for i in list_sql_warehouses(
#             host, headers
#         )["warehouses"]
#     }
#     print(warehouse_dict)
#     if warehouse_name in warehouse_dict:
#         print("Warehouse already exists")
#         wh_json["id"] = warehouse_dict[warehouse_name]
#         main_wh_exists = True

#     if not main_wh_exists:
#         print(f"Creating new warehose named as {warehouse_name}")
#         wh_json = create_sql_warehouse(base_url, headers, warehouse_name)

#     print(wh_json)

#     sql_statement = "SHOW DATABASES"
#     all_db_df = get_df_from_sql_statement(
#         base_url=base_url,
#         headers=headers,
#         warehouse_id=wh_json["id"],
#         statement=sql_statement
#     )
#     databases = [db['databaseName'] for db in all_db_df.collect()]

#     # Get metadata for all tables
#     all_metadata = []
#     for db in databases:
#         sql_statement = f"SHOW TABLES IN {db}"
#         all_table_df = get_df_from_sql_statement(
#             base_url=base_url,
#             headers=headers,
#             warehouse_id=wh_json["id"],
#             statement=sql_statement
#         )
#         tables = [tbl['tableName'] for tbl in all_table_df.collect()]
#         for table in tables:
#             metadata = get_table_metadata(db, table, base_url, headers, wh_json)
#             all_metadata.append(metadata)

#     json_schema = StructType([
#         StructField("database", StringType(), True),
#         StructField("table", StringType(), True),
#         StructField("schema", StringType(), True),
#         StructField("details", StringType(), True)
#     ])
    
#     metadata_df = (
#         spark
#         .createDataFrame(all_metadata,json_schema)
#         .select("database","table")
#         .withColumn("full_table_name", concat(col("database"), lit("."), col("table")))
#         .drop(*["database","table"])
#     )
#     return metadata_df

# COMMAND ----------

# def combine_db_with_tables(db_name, table_arr):
#     full_table_names = [f"{db_name}.{table}" for table in table_arr]
#     return full_table_names

# COMMAND ----------

# def main_function_for_full_table_names_new(host,headers,warehouse_name):
#     base_url = "https://"+host+"/api/2.0"

#     wh_json = {}
#     main_wh_exists = False
    
#     warehouse_dict = {
#         i["name"]: i["id"] for i in list_sql_warehouses(
#             host, headers
#         )["warehouses"]
#     }
#     if warehouse_dict is not None and warehouse_name in warehouse_dict:
#         print("Warehouse already exists")
#         wh_json["id"] = warehouse_dict[warehouse_name]
#         main_wh_exists = True

#     if warehouse_dict is None or not main_wh_exists:
#         print(f"Creating new warehose named as {warehouse_name}")
#         wh_json = create_sql_warehouse(base_url, headers, warehouse_name)

#     print(wh_json)

#     sql_statement = "SHOW DATABASES"
#     all_db_df = get_df_from_sql_statement(
#         base_url=base_url,
#         headers=headers,
#         warehouse_id=wh_json["id"],
#         statement=sql_statement
#     )
#     databases = [db['databaseName'] for db in all_db_df.collect()]

#     # Get metadata for all tables
#     all_full_tables = []
#     for db in databases:
#         sql_statement = f"SHOW TABLES IN {db}"
#         all_table_df = get_df_from_sql_statement(
#             base_url=base_url,
#             headers=headers,
#             warehouse_id=wh_json["id"],
#             statement=sql_statement
#         )
#         tables = [tbl['tableName'] for tbl in all_table_df.collect()]
#         main_arr = combine_db_with_tables(db,tables)
#         all_full_tables.extend(main_arr)
#         all_full_tables = [(i) for i in all_full_tables]
        
#     print(all_full_tables)
#     json_schema = StructType([StructField('FullTableName', StringType(), True)])
#     all_full_tables_tuples = [(table,) for table in all_full_tables]
#     metadata_df = (
#         spark
#         .createDataFrame(all_full_tables_tuples, json_schema)
#     )

#     return metadata_df

# COMMAND ----------

# warehouse_name = "Temp_2X-Small_SQL_Warehouse"
# df1 = main_function_for_full_table_names_new(source_host,source_headers,warehouse_name)
# df2 = main_function_for_full_table_names_new(destination_host,destination_headers,warehouse_name)

# COMMAND ----------

# artifact_name = "FullTableName"
# final_table_df = get_comparision_df(df1,df2,artifact_name)

# COMMAND ----------

# final_table_df.display()

# COMMAND ----------

# def delete_sql_warehouse(source_host, headers, warehouse_id):
#     url = f"https://{source_host}/api/2.0/sql/warehouses/{warehouse_id}"
#     response = requests.delete(url, headers=headers)
    
#     if response.status_code == 200:
#         print(f"Deleted the SQL warehouse with ID: {warehouse_id} successfully.")
#         return response.json()
#     else:
#         print("Failed to delete SQL warehouse.")
#         print(f"Status code: {response.status_code}")
#         print(f"Response: {response.text}")
#         return None
    
# source_warehouse_dict = {
#     i["name"]: i["id"] for i in list_sql_warehouses(
#         source_host, source_headers
#     )["warehouses"]
# }
# delete_sql_warehouse(source_host, source_headers, source_warehouse_dict[warehouse_name])

# destination_warehouse_dict = {
#     i["name"]: i["id"] for i in list_sql_warehouses(
#         destination_host, destination_headers
#     )["warehouses"]
# }
# delete_sql_warehouse(destination_host, destination_headers, destination_warehouse_dict[warehouse_name])

# COMMAND ----------

# MAGIC %md ### List Queries

# COMMAND ----------

def get_query_list_json(base_url, headers):
    posturl = f"https://{base_url}/api/2.0/sql/queries"
    params = {
        "page_size": 20
    }

    all_queries = []
    
    page_token = None
    has_next_page = True
    page_number = 0

    while has_next_page:
        if page_token:
            params["page_token"] = page_token

        response = requests.get(posturl, headers=headers, params=params)

        if response.status_code == 200:
            query_data = response.json()
            
            # Extend the all_queries list with the queries from the current page
            all_queries.extend(query_data["results"])

            # Check if there is a next page
            page_token = query_data.get("next_page_token", None)
            if page_token:
                has_next_page = True
            else:
                has_next_page = False
            
        else:
            print(f"Request failed with status code: {response.status_code}")
            print("Error:", response.json())
            break
        
        print(page_number)
        page_number += 1

    return all_queries

# COMMAND ----------

# def list_queries(host,headers):
#     params={}
#     url = f"https://{host}/api/2.0/sql/queries"
#     response = requests.get(url, headers=headers, params=params)
#     if response.status_code == 200:
#         return response.json()
#     else:
#         print(f"Error: {response.status_code} - {response.text}")

# COMMAND ----------

def get_df_from_dataframe(host,headers):
    
    # main_lst = [(i["display_name"],) for i in list_queries(host,headers)["results"]] 
    main_lst = [(i["display_name"],) for i in get_query_list_json(host,headers)] 

    schema = StructType([StructField("querie_name", StringType(), True)])
    return (
        spark
        .createDataFrame(main_lst,schema)
        .withColumn("Heading",lit("job"))
    )

# COMMAND ----------

df1 = get_df_from_dataframe(source_host,source_headers)
df2 = get_df_from_dataframe(destination_host,destination_headers)

artifact_name = "querie_name"
final_queries_df = get_comparision_df(df1,df2,artifact_name)

# COMMAND ----------

final_queries_df.display()

# COMMAND ----------

# MAGIC %md ### Final Result

# COMMAND ----------

temp_arr = [final_metadata_df
            #,final_table_df
            ,final_workflow_df,final_queries_df]

final_artifact_df = None
for i in temp_arr:
    if final_artifact_df is None:
        final_artifact_df = i
    else:
        final_artifact_df = final_artifact_df.unionByName(i, allowMissingColumns=True)

# COMMAND ----------

final_artifact_df.display()

# COMMAND ----------

final_artifact_df.write.mode("overwrite").saveAsTable("default.final_artifact_data")

# COMMAND ----------

spark.table("default.final_artifact_data").columns

# COMMAND ----------

# MAGIC %sql
# MAGIC select distinct Heading
# MAGIC from default.final_artifact_data

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC select *
# MAGIC from default.final_artifact_data
# MAGIC where --Heading = 'workflow_name' and 
# MAGIC exists_in_both = False
# MAGIC and Ithaka not like '/Repos%'
# MAGIC Order by 1,2