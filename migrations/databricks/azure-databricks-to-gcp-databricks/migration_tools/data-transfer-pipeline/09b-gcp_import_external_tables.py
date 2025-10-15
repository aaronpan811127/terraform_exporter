# Databricks notebook source
from pyspark.sql import SparkSession, Row
from concurrent.futures import ThreadPoolExecutor, as_completed
from pyspark.sql.functions import col, lit
from datetime import datetime
import traceback

# COMMAND ----------

# MAGIC %run ./00-config

# COMMAND ----------

df_schemas_sql = spark.sql(f"select * from delta.`{gcp_create_table_sql}` where order = 1")
df_tables_sql = spark.sql(f"select * from delta.`{gcp_create_table_sql}` where order = 2")

# COMMAND ----------


# Collect the necessary information to a list of tuples (database, table name, SQL command)
commands_info_schemas = df_schemas_sql.collect()
commands_info_tables = df_tables_sql.collect()

# COMMAND ----------

# Function to execute SQL command and return the result with additional information
def execute_sql_command_and_return_info(command_info):
    command = command_info.create_table_sql
    current_date = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    try:
        # Execute the SQL command
        result_df = spark.sql(command)
        # Assuming successful execution, create a dictionary with the required information
        info_dict = {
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
def run_parallel_sql(commands_info):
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
    return final_df

# COMMAND ----------

df_final_schemas = run_parallel_sql(commands_info_schemas)

# COMMAND ----------

df_final_tables = run_parallel_sql(commands_info_tables)

# COMMAND ----------

df_final = df_final_schemas.union(df_final_tables)

# COMMAND ----------

#save table
df_final.write.format("delta").mode("append").option("mergeSchema", "true").save(gcp_create_tables_sql_history)
