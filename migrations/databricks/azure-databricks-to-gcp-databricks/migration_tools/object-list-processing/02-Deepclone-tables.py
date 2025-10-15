# Databricks notebook source
# MAGIC %md
# MAGIC ## Deep Clone managed tables and external tables stored in the managed Azure Storage Account

# COMMAND ----------

# MAGIC %run ./00-config

# COMMAND ----------

from pyspark.sql import SparkSession, Row
from concurrent.futures import ThreadPoolExecutor, as_completed
from pyspark.sql.functions import col, lit
from datetime import datetime
import traceback

# COMMAND ----------

df = spark.read.format("delta").load(checkpoint_migration_database)

# COMMAND ----------

# Filter the DataFrame for rows where transfer_method is 'deepclone'
commands_df = df.filter((col("transfer_method") == "deepclone") & (col("does_location_exists") == True))

# Collect the necessary information to a list of tuples (database, table name, SQL command)
commands_info = commands_df.select("database", "name", "deepclone_statement").rdd.map(lambda x: (x[0], x[1], x[2])).collect()


# COMMAND ----------

# Function to execute SQL command and return the result with additional information
def execute_sql_command_and_return_info(command_info):
    database, table_name, command = command_info
    current_date = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    try:
        # Execute the SQL command
        result_df = spark.sql(command)
        # Assuming successful execution, create a dictionary with the required information
        info_dict = {
            "database": database,
            "table_name": table_name,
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
            "table_name": table_name,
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
with ThreadPoolExecutor(max_workers=8) as executor:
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
final_df.write.format("delta").mode("append").option("mergeSchema", "true").save(deepclone_staging_status_database)
