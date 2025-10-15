# Databricks notebook source
# MAGIC %md
# MAGIC ## Imports

# COMMAND ----------

pip install google-cloud google-cloud-secret-manager google-crc32c

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

from delta.tables import *
from pyspark.sql import DataFrame
import os
from typing import Tuple, Dict
import pyspark.sql.functions as F
from pyspark.sql.types import StructType, StructField, StringType, BooleanType
from concurrent.futures import ThreadPoolExecutor, as_completed

# COMMAND ----------

# MAGIC %md
# MAGIC ## Widgets

# COMMAND ----------

dbutils.widgets.removeAll()
dbutils.widgets.text("workspace", "", "workspace")
dbutils.widgets.text("workspace_url", "", "workspace_url")
dbutils.widgets.text("table_info", "", "table_info")
dbutils.widgets.text("table_comparison_location", "", "table_comparison_location")
dbutils.widgets.text("storage_account_name", "devdataengggov", "storage_account_name")
dbutils.widgets.text("container_name", "databricks-migration", "container_name")
dbutils.widgets.dropdown("method", "fast", ["fast", "slow"], "method")
dbutils.widgets.text("checkpoint_migration_database", "","checkpoint_migration_database")
dbutils.widgets.text("gcp_project_id", "", "gcp_project_id")
dbutils.widgets.text("gcp_workspace_secret_key", "", "gcp_workspace_secret_key")

# COMMAND ----------

# MAGIC %md
# MAGIC ##Variables

# COMMAND ----------

workspace = dbutils.widgets.get("workspace")
workspace_url = dbutils.widgets.get("workspace_url")
table_info = dbutils.widgets.get("table_info")
table_comparison_location = dbutils.widgets.get("table_comparison_location")
storage_account_name = dbutils.widgets.get("storage_account_name")
container_name = dbutils.widgets.get("container_name")
method = dbutils.widgets.get("method")
checkpoint_migration_database = dbutils.widgets.get("checkpoint_migration_database")
gcp_project_id = dbutils.widgets.get("gcp_project_id")
gcp_workspace_secret_key = dbutils.widgets.get("gcp_workspace_secret_key")

num_executors = len(spark.sparkContext._jsc.sc().statusTracker().getExecutorInfos())

# COMMAND ----------

# MAGIC %md
# MAGIC ##Functions

# COMMAND ----------

def get_dir_content(ls_path, base_path):

    for dir_path in dbutils.fs.ls(ls_path):
        if dir_path.isFile():
            df_dict = {}
            df_dict["full_path"] = dir_path.path
            df_dict["base_path"] = base_path
            df_dict["file_name"] = dir_path[1]
            df_dict["size"] = dir_path[2]
            yield df_dict
        elif dir_path.isDir() and ls_path != dir_path.path:
            yield from get_dir_content(dir_path.path, base_path)

# COMMAND ----------

def get_table_info(table_location, table_searched = ""):

    count_files = 0
    total_size_files = 0
    avg_size_files = 0

    try:

        source_list = list(get_dir_content(table_location, table_location))
        source_df = spark.createDataFrame(source_list)

        table_format = "delta"
        file_format = "parquet"
        has_parquet = False
        has_orc = False
        has_csv = False
        has_json = False
        has_text = False
        has_bin = False
        has_partition = False

        try:
            delta_location = (table_location + "/_delta_log")
            dbutils.fs.ls(delta_location)
            has_parquet, has_bin, has_partition =  (source_df.withColumn("has_parquet", F.col("file_name").like("%.parquet%"))
                                                            .withColumn("has_bin", F.col("file_name").like("%.bin%"))
                                                            .withColumn("has_partition", F.col("full_path").like("%=%"))
                                                            .select(F.max("has_parquet").alias("has_parquet"), 
                                                                    F.max("has_bin").alias("has_bin"),
                                                                    F.max("has_partition").alias("has_partition"))
                                                            .collect()[0])
            has_json = True
        except:
            has_parquet, has_orc, has_csv, has_json, has_text, has_bin, has_partition = (source_df.withColumn("has_parquet", F.col("file_name").like("%.parquet%"))
                                                                                            .withColumn("has_orc", F.col("file_name").like("%.orc%"))
                                                                                            .withColumn("has_csv", F.col("file_name").like("%.csv%"))
                                                                                            .withColumn("has_json", F.col("file_name").like("%.json%"))
                                                                                            .withColumn("has_text", F.col("file_name").like("%.text%"))
                                                                                            .withColumn("has_bin", F.col("file_name").like("%.bin%"))
                                                                                            .withColumn("has_partition", F.col("full_path").like("%=%"))
                                                                                            .select(F.max("has_parquet").alias("has_parquet"), F.max("has_orc").alias("has_orc"), F.max("has_csv").alias("has_csv"),
                                                                                                    F.max("has_json").alias("has_json"), F.max("has_text").alias("has_text"), F.max("has_bin").alias("has_bin"),
                                                                                                    F.max("has_partition").alias("has_partition"))
                                                                                            .collect()[0])
            
            if(has_parquet == True and has_json == True):
                table_format = "delta"
                file_format = "parquet"
            elif(has_bin == True and has_json == True):
                table_format = "delta"
                file_format = "bin"
            elif(has_parquet == True):
                table_format = "parquet"
                file_format = "parquet"
            elif(has_orc == True):
                table_format = "orc"
                file_format = "orc"
            elif(has_csv == True):
                table_format = "csv"
                file_format = "csv"
            elif(has_json == True):
                table_format = "json"
                file_format = "json"
            elif(has_text == True):
                table_format = "text"
                file_format = "text"

        partition = has_partition

        if ((has_partition == False) and (table_format == "delta")):
            try:
                spark.sql(f"""SHOW PARTITIONS delta.`{table_location}`""")
                partition = True
            except:
                partition = False

        try:
            count_files, total_size_files, avg_size_files = (source_df.filter((F.col("file_name").like(f"%.{file_format}%")) & 
                                                                            (~F.col("full_path").like("%_delta_log/%")))
                                                                    .groupBy("base_path")
                                                                    .agg(F.count("file_name").alias("count_files"), 
                                                                        F.round(F.sum("size") / 1e6, 2).alias("total_size_files"), 
                                                                        F.round(F.avg("size") / 1e6, 2).alias("avg_size_files"))
                                                                    .select("count_files", "total_size_files", "avg_size_files")
                                                                    .collect()[0])
        except:
            count_files = 0
            total_size_files = 0
            avg_size_files = 0

    except:
        list_types = ["delta", "parquet", "orc", "csv", "json", "text"]
        desc_table = (spark.sql(f"desc extended {table_searched}")
                                .filter("col_name in ('Table Properties', 'Type', '# Partition Information')")
                                .select("data_type")
                                .withColumn("data_type",F.when(F.col("data_type").like("%delta.minReaderVersion%"),"delta") 
                                                    .when(F.col("data_type").like("%classification=parquet%"),"parquet")
                                                    .when(F.col("data_type").like("%classification=orc%"),"orc")
                                                    .when(F.col("data_type").like("%classification=csv%"),"csv")
                                                    .when(F.col("data_type").like("%classification=json%"),"json")
                                                    .when(F.col("data_type").like("%classification=text%"),"text")
                                                    .otherwise(F.col("data_type"))).collect())
        if desc_table[0][0] == "":
            partition = True
            if desc_table[1][0] in list_types: 
                table_format = desc_table[1][0]
                table_type = desc_table[2][0]
            else:
                table_type = desc_table[1][0]
                table_format = desc_table[2][0]
        else:
            partition = False
            if desc_table[0][0] in list_types: 
                table_format = desc_table[0][0]
                table_type = desc_table[1][0]
            else:
                table_type = desc_table[0][0]
                table_format = desc_table[1][0]
    
    
    quant_optimize = 0
    quant_vacuum = 0

    if(table_format == "delta"):
        try:
            quant_optimize, quant_vacuum = (spark.sql("desc history delta.`{table_location}`")
                                                .withColumn("optimize", F.when(F.col("operation") == "OPTIMIZE",1,).otherwise(0))
                                                .withColumn("vacuum",   F.when(F.col("operation") == "VACUUM",1).otherwise(0))
                                                .select(F.sum("optimize").alias("quant_optimize"), F.sum("vacuum").alias("quant_vacuum")).collect()[0])
        except:
            quant_optimize = 0
            quant_vacuum = 0

    info_dict = {}
    info_dict['table_format'] = table_format
    info_dict['count_files'] = count_files
    info_dict['total_size_files'] = total_size_files
    info_dict['avg_size_files'] = avg_size_files
    info_dict['quant_optimize'] = quant_optimize
    info_dict['quant_vacuum'] = quant_vacuum
    info_dict['partition'] = partition

    return info_dict

# COMMAND ----------

def normal_compare_tables(info_dict_table1: dict, info_dict_table2: dict):
    """
    Quickly compare two spark dataframes via the following criteria:
    - Row count
    - Column names
    """
    diff_report = {}

    # Check table_format
    diff_report['check_table_format'] = info_dict_table1['table_format'] == info_dict_table2['table_format']

    # Check count_files
    diff_report['check_count_files'] = info_dict_table1['count_files'] == info_dict_table2['count_files']

    # Check total_size_files
    diff_report['check_total_size_files'] = info_dict_table1['total_size_files'] == info_dict_table2['total_size_files']

    # Check avg_size_files
    diff_report['check_avg_size_files'] = info_dict_table1['avg_size_files'] == info_dict_table2['avg_size_files']

    # Check quant_optimize
    diff_report['check_quant_optimize'] = info_dict_table1['quant_optimize'] == info_dict_table2['quant_optimize']

    # Check quant_vacuum
    diff_report['check_quant_vacuum'] = info_dict_table1['quant_vacuum'] == info_dict_table2['quant_vacuum']

    # Check partition
    diff_report['check_is_partition'] = info_dict_table1['partition'] == info_dict_table2['partition']
    
    return diff_report


def fast_compare_tables(table_1: DataFrame, table_2: DataFrame):
    """
    Quickly compare two spark dataframes via the following criteria:
    - Row count
    - Column names
    """
    diff_report = {}

    # Check counts
    diff_report['check_count'] = table_1.count() == table_2.count()

    # Check columns
    diff_report['check_columns'] = str(table_1.printSchema) == str(table_2.printSchema)

    # Compare tables report
    diff_report["except_all"] = "Not Applicable"
    
    return diff_report


def slow_compare_tables(table_1: DataFrame, table_2: DataFrame):
    """
    Slowly (and thoroughly) compare two spark dataframes via the following criteria:
    - All values are identical
    """

    diff_report = {}

    # Fast comparison
    diff_report = fast_compare_tables(table_1, table_2)

    mismatch_df = table_1.exceptAll(table_2).count()
    mismatch_count = mismatch_df
    
    # Compare tables except_all
    if mismatch_count != 0:
        diff_report["except_all"] = "Data check failed. Tables have different rows"
        if mismatch_count > 1000000:
            diff_report["except_all"] = ("Data check failed. Found more than 1M mis-matching records so only saving first 1M in output: \n" + 
                                          mismatch_df.limit(1000000).toPandas())
    else:
        diff_report["except_all"] = "Data check passed."
    
    return diff_report


def compare_tables(path_1: str, path_2: str, method='fast', verbose=False) -> dict:
    assert method in ['fast', 'slow'], "Method must be either 'fast' or 'slow'"

    # TODO: print concise and readable output when verbose=True and tables are not equal
    df_dict = {}

    info_dict_table1 = get_table_info(path_1)
    info_dict_table2 = get_table_info(path_2)

    try:
        table_1 = spark.read.format(info_dict_table1['table_format']).load(path_1)
        table_2 = spark.read.format(info_dict_table2['table_format']).load(path_2)

        df_dict = normal_compare_tables(info_dict_table1, info_dict_table2)

        if method =='fast':
            df_dict |= fast_compare_tables(table_1, table_2)
        else:
            df_dict |= slow_compare_tables(table_1, table_2)
    except Exception as e:
        error = str(e)
        print(f"Table comparison error: azure_table: {path_1} gcp_table {path_2} exception -> {error}" )
        return

    return df_dict

# COMMAND ----------

def get_latest_secret(project_id: str, secret_id: str):
    """
    Get information about the given secret. This only returns metadata about
    the secret container, not any secret material.
    """

    # Import the Secret Manager client library.
    from google.cloud import secretmanager
    import google_crc32c

    # Create the Secret Manager client.
    client = secretmanager.SecretManagerServiceClient()

    # Build the resource name of the secret.
    parent = client.secret_path(project_id, secret_id)

    #get the most recent secrets version
    secret_versions = client.list_secret_versions(request={"parent": parent})
    secret_versions_latest_id = secret_versions.versions[0].name

    # Access the secret version.
    response = client.access_secret_version(request={"name": secret_versions_latest_id})

    # Verify payload checksum.
    crc32c = google_crc32c.Checksum()
    crc32c.update(response.payload.data)
    if response.payload.data_crc32c != int(crc32c.hexdigest(), 16):
        raise("Data corruption detected.")

    secret = response.payload.data.decode("UTF-8")
    return secret

# COMMAND ----------

def create_azure_container_location(container_name: str, storage_account_name: str, gcp_project_id: str, gcp_secret_id: str):
    import json

    sas_token = json.loads(
        get_latest_secret(gcp_project_id, gcp_secret_id)
    )['sasToken']

    spark.conf.set(
        f"fs.azure.sas.{container_name}.{storage_account_name}.blob.core.windows.net",
        f"?{sas_token}"
    )

    return f"wasbs://{container_name}@{storage_account_name}.blob.core.windows.net/"

# COMMAND ----------

def execute_command(method: str, workspace: str, table: str, azure_location: str, gcp_location: str, container_name: str, storage_account_name: str, gcp_project_id: str, gcp_sas_token_secret_key: str):

    azure_location = create_azure_container_location(container_name, storage_account_name, gcp_project_id, gcp_sas_token_secret_key) + azure_location
        
    list_comparison = []
    
    df_dict = {}
    df_dict["workspace"] = workspace
    df_dict["table"] = table

    df_dict |= compare_tables(azure_location, gcp_location, method= method, verbose=True)

    list_comparison.append(df_dict)

    return spark.createDataFrame(list_comparison)

# COMMAND ----------

# MAGIC %run ./generate-comparison_tool-src-table

# COMMAND ----------

df_src_tables_to_compare = src_tables_to_compare(checkpoint_migration_database, workspace, workspace_url, gcp_project_id, gcp_workspace_secret_key)
df_src_tables_to_compare.createOrReplaceTempView(table_info)

# COMMAND ----------

df_info = spark.sql(f"""
                    select distinct 
                    workspace, 
                    table, 
                    azure_location, 
                    gcp_location, 
                    container_name, 
                    storage_account_name, 
                    gcp_project_id, 
                    gcp_sas_token_secret_key 
                    from {table_info} 
                    where 
                        workspace = '{workspace}'
                    and
                        container_name = '{container_name}'
                    """)
display(df_info)

# COMMAND ----------

# List to hold the results DataFrames
results_dfs = []

# Create a thread pool and execute the SQL commands
with ThreadPoolExecutor(max_workers=num_executors) as executor:
    # Submit all SQL commands to the executor
    future_to_command_info = {executor.submit(execute_command, method, list_info['workspace'], list_info['table'], list_info['azure_location'], list_info['gcp_location'], list_info['container_name'], list_info['storage_account_name'], list_info['gcp_project_id'], list_info['gcp_sas_token_secret_key']): list_info for list_info in df_info.collect()}
    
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

final_df = (final_df.select("workspace", "table", "check_table_format", "check_columns", "check_count", "check_count_files",
                            "check_avg_size_files", "check_total_size_files", "check_is_partition", "check_quant_optimize", "check_quant_vacuum", "except_all"))

# COMMAND ----------

try:
    deltaTable = DeltaTable.forPath(spark, table_comparison_location)

    (deltaTable.alias('info') 
    .merge(
        final_df.alias('info_new'),
        'info.workspace = info_new.workspace AND info.table = info_new.table'
    ) 
    .whenMatchedUpdate(set =
        {
        "workspace": "info_new.workspace",
        "table": "info_new.table",
        "check_table_format": "info_new.check_table_format",
        "check_columns": "info_new.check_columns",
        "check_count": "info_new.check_count",
        "check_count_files": "info_new.check_count_files",
        "check_avg_size_files": "info_new.check_avg_size_files",
        "check_total_size_files": "info_new.check_total_size_files",
        "check_is_partition": "info_new.check_is_partition",
        "check_quant_optimize": "info_new.check_quant_optimize",
        "check_quant_vacuum": "info_new.check_quant_vacuum",
        "except_all": "info_new.except_all"
        }
    ) 
    .whenNotMatchedInsert(values =
        {
        "workspace": "info_new.workspace",
        "table": "info_new.table",
        "check_table_format": "info_new.check_table_format",
        "check_columns": "info_new.check_columns",
        "check_count": "info_new.check_count",
        "check_count_files": "info_new.check_count_files",
        "check_avg_size_files": "info_new.check_avg_size_files",
        "check_total_size_files": "info_new.check_total_size_files",
        "check_is_partition": "info_new.check_is_partition",
        "check_quant_optimize": "info_new.check_quant_optimize",
        "check_quant_vacuum": "info_new.check_quant_vacuum",
        "except_all": "info_new.except_all"
        }
    ) 
    .execute())
    print("merge")
except Exception as e:
    print("error: " + str(e))
    final_df.write.format("delta").save(table_comparison_location)

# COMMAND ----------

display(spark.read.load(table_comparison_location))
