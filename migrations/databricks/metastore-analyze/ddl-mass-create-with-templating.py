# Databricks notebook source
df_silver = spark.read.load('/migration/hive-metastore/silver')

display(df_silver)

# COMMAND ----------

# DBTITLE 1,Get list of tables and DDL templates
df_ddl = spark.sql("""
  select 
    db_name
    ,table_name
    ,table_details['Location'] as data_location
    ,createtab_stmt_serde_template as ddl_template
    ,table_details
    ,*
  from delta.`/migration/hive-metastore/silver`
  where db_name = 'gcss_raw_prod'
  and table_name ilike '%link%'
  and is_hive_serde_backend = 1
""")

# COMMAND ----------

# DBTITLE 1,Define a function and some simple single record test that created DDL script for one table
def get_ddl_script(ddl_template, db_name, table_name, location):
  ddl_create_script = ddl_template.format(db_name=db_name, table_name=table_name, location=location)
  ddl_drop_if_exists_script = f"DROP TABLE IF EXISTS {db_name}.{table_name}"
  
  return f"{ddl_drop_if_exists_script};\n{ddl_create_script};\n"


#experiment with mapping on one table to get correct replacement rules
r = df_ddl.first()
#print(r)
db_name = "gtest_" + r.db_name
table_name=r.table_name
location=r.data_location

print(get_ddl_script(r.ddl_template, db_name, table_name, location))

# COMMAND ----------

# DBTITLE 1,build dictionary (key is tuple of database name and table name) of DDL statements
ddl_scripts = {}

for r in df_ddl.collect():  
  #change mapping here
  db_name = "gtest_" + r.db_name
  table_name=r.table_name
  location=r.data_location
  
  ddl_script = get_ddl_script(r.ddl_template, db_name, table_name, location)
  
  ddl_scripts[(r.db_name, r.table_name)] = ddl_script
  

# COMMAND ----------

# DBTITLE 1,All tables
list(ddl_scripts)

# COMMAND ----------

# DBTITLE 1,Sample ddl for fist table
print(ddl_scripts[list(ddl_scripts)[0]])

# COMMAND ----------

# DBTITLE 1,Mass DDL create function
import pyspark.sql.functions as F
from joblib import Parallel, delayed
from datetime import datetime

def execute_ddl(ddl_script):
  #spark.sql(ddl_script)
  print("mock executing:", ddl_script)
  
ddl_tasks = [
  delayed(execute_ddl)(ddl_script)
  for k, ddl_script in ddl_scripts.items()
]

ddl_create_results = Parallel(n_jobs=8, backend="threading", verbose=100)(ddl_tasks)
ddl_create_results

# COMMAND ----------


