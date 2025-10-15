# Databricks notebook source
# MAGIC %md
# MAGIC ## Uninstall old Databricks CLI

# COMMAND ----------

# MAGIC %pip uninstall databricks_cli --yes

# COMMAND ----------

# MAGIC %md
# MAGIC ## Install pexpect

# COMMAND ----------

# MAGIC %pip install pexpect

# COMMAND ----------

# MAGIC %md
# MAGIC ## Install newest Databricks CLI

# COMMAND ----------

# MAGIC %sh
# MAGIC curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh | sh

# COMMAND ----------

# MAGIC %sh pip install /root/bin/databricks

# COMMAND ----------

# MAGIC %md
# MAGIC ## Install python3.10-venv

# COMMAND ----------

# MAGIC %sh 
# MAGIC apt install python3.10-venv --yes

# COMMAND ----------

# MAGIC %sh 
# MAGIC env -i PATH=/local_disk0/.ephemeral_nfs/cluster_libraries/python/bin:/databricks/.pyenv/bin:/usr/local/nvidia/bin:/databricks/python3/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/snap/bin HOME=/root /root/bin/databricks labs install ucx 

# COMMAND ----------

# MAGIC %md
# MAGIC ## Imports

# COMMAND ----------

import os
import json
import subprocess
import pexpect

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
dbutils.widgets.dropdown("ucx_action", "reinstall", ["install", "uninstall", 'reinstall'], "Action")
dbutils.widgets.dropdown("run_job", "yes", ["yes", "no"], "Run assessment job")
dbutils.widgets.dropdown("resend_command_time", "2", ["1", "2", '3', "4", "5", "6", "7", "8", "9", "10"], "Resend command time (minutes)")
dbutils.widgets.dropdown("cluster_start_time", "6", ["2", "4", '6', "8", "10", "12", "14", "16", "18", "20"], "Cluster start time (minutes)")
dbutils.widgets.text("storage_location", "dbfs:/user/hive/warehouse", "storage_location")

# COMMAND ----------

ucx_action = dbutils.widgets.get("ucx_action")
run_job = dbutils.widgets.get("run_job")
resend_command_time = int(dbutils.widgets.get("resend_command_time")) * 60
cluster_start_time = int(dbutils.widgets.get("cluster_start_time")) * 60
storage_location = dbutils.widgets.get("storage_location")

if storage_location.endswith('/'):
        storage_location = storage_location[:-1]

# COMMAND ----------

# MAGIC %md
# MAGIC ##Workspaces to install ucx

# COMMAND ----------


df = getBootstrapDataFrame()
display(df)

# COMMAND ----------

# MAGIC %md
# MAGIC ##Create Databricks CLI profile

# COMMAND ----------

source = """; The profile defined in the DEFAULT section is to be used as a fallback when no profile is explicitly specified.
[DEFAULT]
"""

df_list = df.collect()
for item in df_list: 
    source = source + f"""
[{item['workspace_name']}]
host  = {item['workspace_url']}
token = {item['token']}
"""

with open ("/root/.databrickscfg", mode='w') as f: 
    f.write(source)

os.chmod("/root/.databrickscfg", 755)

# COMMAND ----------

# MAGIC %md
# MAGIC ##Create script to install ucx

# COMMAND ----------

source = """#!/bin/bash

PROFILE=$1

env -i \
PATH=/local_disk0/.ephemeral_nfs/cluster_libraries/python/bin:/databricks/.pyenv/bin:/usr/local/nvidia/bin:/databricks/python3/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/snap/bin \
HOME=/root \
/root/bin/databricks labs install ucx  --profile $PROFILE
"""

with open ("/tmp/ucx_install.sh", mode='w') as f: 
    f.write(source)

os.chmod("/tmp/ucx_install.sh", 755)

# COMMAND ----------

# MAGIC %md
# MAGIC ##Create script to uninstall ucx

# COMMAND ----------

source = """#!/bin/bash

PROFILE=$1

env -i \
PATH=/local_disk0/.ephemeral_nfs/cluster_libraries/python/bin:/databricks/.pyenv/bin:/usr/local/nvidia/bin:/databricks/python3/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/snap/bin \
HOME=/root \
/root/bin/databricks labs uninstall ucx --profile $PROFILE
"""

with open ("/tmp/ucx_uninstall.sh", mode='w') as f: 
    f.write(source)

os.chmod("/tmp/ucx_uninstall.sh", 755)

# COMMAND ----------

# MAGIC %md
# MAGIC ##Create script to run the assessment job

# COMMAND ----------

source = """#!/bin/bash

PROFILE=$1

env -i \
PATH=/local_disk0/.ephemeral_nfs/cluster_libraries/python/bin:/databricks/.pyenv/bin:/usr/local/nvidia/bin:/databricks/python3/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/snap/bin \
HOME=/root \
/root/bin/databricks labs ucx ensure-assessment-run --profile $PROFILE
"""

with open ("/tmp/ucx_assessment.sh", mode='w') as f: 
    f.write(source)

os.chmod("/tmp/ucx_assessment.sh", 755)

# COMMAND ----------

# MAGIC %md
# MAGIC ##Create script to run cp python_script

# COMMAND ----------

source = """#!/bin/bash

PROFILE=$1

env -i \
PATH=/local_disk0/.ephemeral_nfs/cluster_libraries/python/bin:/databricks/.pyenv/bin:/usr/local/nvidia/bin:/databricks/python3/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/snap/bin \
HOME=/root \
/root/bin/databricks fs cp /tmp/python_update_script.py dbfs:/tmp/python_update_script.py --profile $PROFILE
"""

with open ("/tmp/ucx_send_update_script.sh", mode='w') as f: 
    f.write(source)

os.chmod("/tmp/ucx_send_update_script.sh", 755)

# COMMAND ----------

source = """#!/bin/bash

PROFILE=$1

env -i \
PATH=/local_disk0/.ephemeral_nfs/cluster_libraries/python/bin:/databricks/.pyenv/bin:/usr/local/nvidia/bin:/databricks/python3/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/snap/bin \
HOME=/root \
/root/bin/databricks fs cp /tmp/python_export_script.py dbfs:/tmp/python_export_script.py --profile $PROFILE
"""

with open ("/tmp/ucx_send_export_script.sh", mode='w') as f: 
    f.write(source)

os.chmod("/tmp/ucx_send_export_script.sh", 755)

# COMMAND ----------

def update_export_ucx_table(workspace_name, workspace_url, token, uc_database, storage_location):

    schema = StructType([StructField("workspace_name", StringType(), True),
                     StructField("workspace_url", StringType(), True),
                     StructField("token", StringType(), True),
                     StructField("uc_database", StringType(), True),
                    ])

    data = [
            (workspace_name,
             workspace_url, 
             token,
             uc_database)
           ]

    df_update = spark.createDataFrame(data, schema)

    #create python script
    code = f"""from pyspark.sql.functions import concat, col, lit, when

df = (spark.table("{uc_database}.tables")
          .withColumn("table_name", concat(col("database"), lit("."), col("name")))
          .withColumn("upgraded_to", when(col("upgraded_to").isNull() ,"").otherwise(col("upgraded_to")))
          .withColumn("view_text", when(col("view_text").isNull() ,"").otherwise(col("view_text")))
    )

df_ext = df.withColumn("describe_extended", concat(lit("describe extended "), col("table_name"))).toPandas()

def describe_extended_sql(x):
    try:
        return spark.sql(x).toPandas().to_string()
    except Exception as e:
        return str(e)

df_ext['describe_extended'] = df_ext['describe_extended'].apply(describe_extended_sql)
spark_df = spark.createDataFrame(df_ext)

(spark_df.drop("table_name").write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "True")
        .saveAsTable("{uc_database}.tables"))
        
print(f"Table {uc_database}.tables updated")
"""

    script_update_path = "/tmp/python_update_script.py"

    with open (script_update_path, mode='w') as f: 
        f.write(code)

    os.chmod(script_update_path, 755)
    print(code)

    child = pexpect.spawn(f'/tmp/ucx_send_update_script.sh {workspace_name}')
    child.expect(pexpect.EOF, timeout=10000)

    #create python script
    code ="""spark.sql(f"CREATE DATABASE IF NOT EXISTS {uc_database}_{workspace_name} LOCATION '{storage_location}/{uc_database}_{workspace_name}'").collect()

databases = spark.sql("show databases").filter("databaseName = '{uc_database}'").collect()

for database in databases:
    tables = spark.sql(f"show tables from {database}").filter("isTemporary = false").collect()
    for table in tables:
        try:
            spark.sql(f"CREATE OR REPLACE TABLE {uc_database}_{workspace_name}.{table} CLONE {uc_database}.{table}")
        except Exception as e:
            print(str(e))
        
print(f"Tables exported")
""".format(uc_database = f'{uc_database}', workspace_name = f'{workspace_name}', storage_location = f'{storage_location}', database= """{database['databaseName']}""", table="""{table['tableName']}""")

    script_export_path = "/tmp/python_export_script.py"

    with open (script_export_path, mode='w') as f: 
        f.write(code)

    os.chmod(script_export_path, 755)
    print(code)

    child = pexpect.spawn(f'/tmp/ucx_send_export_script.sh {workspace_name}')
    child.expect(pexpect.EOF, timeout=10000)

    # create and run job (single node)
    send_jobrun(df, f"dbfs:{script_update_path}", f"dbfs:{script_export_path}")

# COMMAND ----------

def update_ucx_table(workspace_name, workspace_url, token, uc_database):

    schema = StructType([StructField("workspace_name", StringType(), True),
                     StructField("workspace_url", StringType(), True),
                     StructField("token", StringType(), True),
                     StructField("uc_database", StringType(), True),
                    ])

    data = [
            (workspace_name,
             workspace_url, 
             token,
             uc_database)
           ]

    df_update = spark.createDataFrame(data, schema)

    #create python script
    code_update = f"""from pyspark.sql.functions import concat, col, lit, when

df = (spark.table("{uc_database}.tables")
          .withColumn("table_name", concat(col("database"), lit("."), col("name")))
          .withColumn("upgraded_to", when(col("upgraded_to").isNull() ,"").otherwise(col("upgraded_to")))
          .withColumn("view_text", when(col("view_text").isNull() ,"").otherwise(col("view_text")))
    )

df_ext = df.withColumn("describe_extended", concat(lit("describe extended "), col("table_name"))).toPandas()

def describe_extended_sql(x):
    try:
        return spark.sql(x).toPandas().to_string()
    except Exception as e:
        return str(e)

df_ext['describe_extended'] = df_ext['describe_extended'].apply(describe_extended_sql)
spark_df = spark.createDataFrame(df_ext)

(spark_df.drop("table_name").write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "True")
        .saveAsTable("{uc_database}.tables"))
        
print(f"Table {uc_database}.tables updated")
"""

    script_path = "/tmp/python_update_script.py"

    with open (script_path, mode='w') as f: 
        f.write(code_update)

    os.chmod(script_path, 755)

    print(code_update)

    child = pexpect.spawn(f'/tmp/ucx_send_update_script.sh {workspace_name}')
    child.expect(pexpect.EOF, timeout=10000)

    # create and run job (single node)
    send_jobrun(df, f"dbfs:{script_path}")

# COMMAND ----------

def export_ucx_tables(workspace_name, workspace_url, token, uc_database, storage_location):

    schema = StructType([StructField("workspace_name", StringType(), True),
                     StructField("workspace_url", StringType(), True),
                     StructField("token", StringType(), True),
                     StructField("uc_database", StringType(), True),
                    ])

    data = [
            (workspace_name,
             workspace_url, 
             token,
             uc_database)
           ]

    df_update = spark.createDataFrame(data, schema)

    #create python script
    code ="""spark.sql(f"CREATE DATABASE IF NOT EXISTS {uc_database}_{workspace_name} LOCATION '{storage_location}/{uc_database}_{workspace_name}'").collect()

databases = spark.sql("show databases").filter("databaseName = '{uc_database}'").collect()

for database in databases:
    tables = spark.sql(f"show tables from {database}").filter("isTemporary = false").collect()
    for table in tables:
        try:
            spark.sql(f"CREATE OR REPLACE TABLE {uc_database}_{workspace_name}.{table} CLONE {uc_database}.{table}")
        except Exception as e:
            print(str(e))
        
print(f"Tables exported")
""".format(uc_database = f'{uc_database}', workspace_name = f'{workspace_name}', storage_location = f'{storage_location}', database= """{database['databaseName']}""", table="""{table['tableName']}""")

    script_path = "/tmp/python_export_script.py"

    with open (script_path, mode='w') as f: 
        f.write(code)

    os.chmod(script_path, 755)

    print(code)

    child = pexpect.spawn(f'/tmp/ucx_send_export_script.sh {workspace_name}')
    child.expect(pexpect.EOF, timeout=10000)

    # create and run job (single node)
    send_jobrun(df, f"dbfs:{script_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ##Install ucx in all workspaces

# COMMAND ----------

df_list = df.collect()
for item in df_list: 
    workspace_name = item['workspace_name']
    workspace_url = item['workspace_url']
    token = item['token']
    uc_database = item['uc_database']

    if ucx_action == 'uninstall' or ucx_action == 'reinstall': 
        print("ucx_uninstall")
        child = pexpect.spawn(f'/tmp/ucx_uninstall.sh {workspace_name}')
        child.expect('Do you want to uninstall.*') 
        child.sendline('yes') 
        child.expect('Do you want to delete.*') 
        child.sendline('yes')
        child.expect(pexpect.EOF, timeout=10000)

    if ucx_action == 'install' or ucx_action == 'reinstall': 
        print("ucx_install")
        child2 = pexpect.spawn(f'/tmp/ucx_install.sh {workspace_name}')
        child2.expect('Inventory Database stored in hive_metastore.*') 
        child2.sendline(item['uc_database']) 
        child2.expect('Enter a number between.*') 
        child2.sendline('0')  
        child2.expect('Backup prefix.*') 
        child2.sendline('db-temp-') 
        child2.expect('Enter a number between.*') 
        child2.sendline('0') 
        child2.expect('Comma-separated list of workspace group names to migrate.*') 
        child2.sendline('') 
        child2.expect('Log level.*') 
        child2.sendline('INFO') 
        child2.expect('Number of threads.*') 
        child2.sendline('8') 
        child2.expect('Instance pool id.*') 
        child2.sendline('') 
        child2.expect('Do you use Terraform.*') 
        child2.sendline('no')
        child2.expect('Comma-separated list of databases to migrate.*') 
        child2.sendline('')  
        child2.expect('Open config file.*') 
        child2.sendline('no') 
        child2.sendline('no')  
        child2.sendline('no')  
        child2.expect(pexpect.EOF, timeout=10000)

    if run_job == 'yes' and ucx_action != 'uninstall': 
        print("ucx_assessment")
        child3 = pexpect.spawn(f'/tmp/ucx_assessment.sh {workspace_name}')
        child3.expect(pexpect.EOF, timeout=10000)

        update_export_ucx_table(workspace_name, workspace_url, token, uc_database, storage_location)
