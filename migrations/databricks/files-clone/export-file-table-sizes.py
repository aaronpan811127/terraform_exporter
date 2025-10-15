# Databricks notebook source
# MAGIC %run ./lib

# COMMAND ----------

# MAGIC %run ../common

# COMMAND ----------

df_non_delta_tables = spark.sql(f"""
  select distinct 
    db_name
    ,table_name
    ,describe_detail['Provider'] as provider
    ,replace(describe_detail['Location'], 'dbfs:/', '/dbfs/') as data_location
  from delta.`{PathRegistry.metastore_export_bronze_path}`
  where describe_detail['Provider'] <> 'delta'
  and describe_detail['Type'] = 'MANAGED'
  """)

non_delta_tables = [
  x.asDict()
  for x in df_non_delta_tables.collect()
]

display(df_non_delta_tables)
  
print("non delta tables to scan", non_delta_tables)

# COMMAND ----------

import pyspark.sql.functions as F
from joblib import Parallel, delayed

location_size_tasks = [
  delayed(get_path_size)(path=x['data_location'])
  for x in non_delta_tables
]

location_sizes = Parallel(n_jobs=16, backend="threading", verbose=100)(location_size_tasks)

# COMMAND ----------

for x in location_sizes:
  x['exception'] = str(x['exception'])

df = spark.createDataFrame(location_sizes, get_path_size_schema())
df.write.format('delta').mode('overwrite').option('overwriteSchema', 'true').save(PathRegistry.file_info_export_bronze_path)

display(df)
