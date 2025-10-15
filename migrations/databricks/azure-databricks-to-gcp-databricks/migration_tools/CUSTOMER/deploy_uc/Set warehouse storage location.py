# Databricks notebook source
# MAGIC %md
# MAGIC ## Imports

# COMMAND ----------

import requests
import json

# COMMAND ----------

# MAGIC %md
# MAGIC ## Import util

# COMMAND ----------

# MAGIC %run ../utils/util

# COMMAND ----------

# MAGIC %md
# MAGIC ## Widgets

# COMMAND ----------

dbutils.widgets.removeAll()
dbutils.widgets.text("storage_location", "dbfs:/user/hive/warehouse/", "storage_location")

# COMMAND ----------

storage_location = dbutils.widgets.get("storage_location")

# COMMAND ----------

# MAGIC %md
# MAGIC ##Workspaces to set configs

# COMMAND ----------

df = getBootstrapDataFrame()
display(df)

# COMMAND ----------


def set_warehouse_config(df, storage_location):
    for item in df.collect():
        url = item['workspace_url']
        token = item['token']

        headers = {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json"
        }

        response = requests.get(f'{url}/api/2.0/sql/config/warehouses', headers=headers)

        if response.status_code == 200:
            response_data = response.json()
            response_data['data_access_config'] = [{'key': 'spark.sql.warehouse.dir', 'value': f'{storage_location}'}]
            
            response = requests.put(f'{url}/api/2.0/sql/config/warehouses', json=response_data, headers=headers)

            if response.status_code == 200:
                print("Warehouse creations successful")
            else:
                print("There was an error creating the warehouse. Status:", response.status_code)
                try:
                    response_data = response.json()
                    print("Response:", response_data)
                except json.JSONDecodeError:
                    print("Invalid response")
                    raise

# COMMAND ----------

set_warehouse_config(df, storage_location)
