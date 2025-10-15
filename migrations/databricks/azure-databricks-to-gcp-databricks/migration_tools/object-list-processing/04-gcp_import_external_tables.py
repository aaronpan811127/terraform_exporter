# Databricks notebook source
# MAGIC %md
# MAGIC ## Deep Clone managed tables and external tables stored in the managed Azure Storage Account

# COMMAND ----------

from pyspark.sql import SparkSession, Row
from concurrent.futures import ThreadPoolExecutor, as_completed
from pyspark.sql.functions import col, lit
from datetime import datetime
import traceback

# COMMAND ----------

df = spark.read.format("delta").load("gs://dev-us-CUSTOMER-data-engg/databricks-migration/create_table_sql")

# COMMAND ----------

df.display()

# COMMAND ----------


# Collect the necessary information to a list of tuples (database, table name, SQL command)
commands_info = df.collect()

# COMMAND ----------

# Function to execute SQL command and return the result with additional information
def execute_sql_command_and_return_info(command_info):
    command = command_info.create_table_sql
    database = command_info.database
    table = command_info.name
    table_format = command_info.table_format
    current_date = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    try:
        # Execute the SQL command
        result_df = spark.sql(command)
        # Assuming successful execution, create a dictionary with the required information
        info_dict = {
            "database": database,
            "table": table,
            "table_format": table_format,
            "sql_statement": command,
            "date": current_date,
            "status": "Success",
            "error_message": ""
        }
    except Exception as e:
        # In case of an error, capture the error message
        error_message = traceback.format_exc()
        # Create a dictionary with the error information
        info_dict = {
            "database": database,
            "table": table,
            "table_format": table_format,
            "sql_statement": command,
            "date": current_date,
            "status": "Error",
            "error_message": error_message
        }
    # Convert the dictionary to a DataFrame
    info_df = spark.createDataFrame([Row(**info_dict)])
    return info_df

# List to hold the results DataFrames
results_dfs = []


# COMMAND ----------

# Create a thread pool and execute the SQL commands
with ThreadPoolExecutor(max_workers=4) as executor:
    # Submit all SQL commands to the executor
    future_to_command_info = {executor.submit(execute_sql_command_and_return_info, cmd_info): cmd_info for cmd_info in commands_info}
    
    # As each command completes, collect the result DataFrame
    for future in as_completed(future_to_command_info):
        info_df = future.result()
        results_dfs.append(info_df)

# Concatenate the result DataFrames into a single DataFrame
final_df = None
for df in results_dfs:
    if final_df is None:
        final_df = df
    else:
        final_df = final_df.unionByName(df)

# COMMAND ----------

#save table
final_df.write.format("delta").mode("append").option("mergeSchema", "true").save("gs://dev-us-CUSTOMER-data-engg/databricks-migration/create_tables_sql_history")

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from delta.`gs://dev-us-CUSTOMER-data-engg/databricks-migration/create_tables_sql_history`
# MAGIC where date > '2024-03-27 22:45:00'
# MAGIC --and table_format = 'parquet'
# MAGIC and status = 'Error'

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC
# MAGIC create table if not exists `dev-us-CUSTOMER-data-engg`.us_CUSTOMER_cdp_tables.aans_events using parquet location 'gs://dev-us-CUSTOMER-data-engg/us_CUSTOMER_cdp_tables/aans_events';

# COMMAND ----------

spark.read.format("parquet").load("gs://dev-us-CUSTOMER-data-engg/us_CUSTOMER_cdp_tables/aans_events")
