# Databricks notebook source
# MAGIC %pip install databricks-cli

# COMMAND ----------

import pyspark.sql.functions as F
import pandas as pd
from databricks_cli.sdk import ApiClient
from databricks_cli.sdk import service
from pyspark.sql.types import StructType, StructField, StringType
import requests
import json

# COMMAND ----------

def getUsersDataFrame():
    schema = StructType([StructField("azure_user", StringType(), True),
                         StructField("gcp_user", StringType(), True),
                    ])

    # NB: each tuple value corresponds to a set of user emails - a single user could have multiple emails
    data = [ ("XYZ@CUSTOMER.com", "XYZ@CUSTOMER.com"), ] 

    return spark.createDataFrame(data, schema)

display(getUsersDataFrame())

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

