# Databricks notebook source
# MAGIC %run ../common

# COMMAND ----------

# DBTITLE 1,Get list of managed tables from full HMS export
delta_tables = [
  x.asDict()
  for x in spark.sql(f"""
select distinct db_name, table_name
from delta.`{PathRegistry.metastore_export_bronze_path}`
where describe_detail['Provider'] = 'delta'
and describe_detail['Type'] = 'MANAGED'
  """).collect()
]

print("delta tables to scan", delta_tables)

# COMMAND ----------

# DBTITLE 1,Define function to getting delta info per table
import pyspark.sql.functions as F
from joblib import Parallel, delayed

def get_delta_detail_schema():
  return 'struct<db_name:string,table_name:string,exception:string,format:string,id:string,name:string,description:string,location:string,createdAt:timestamp,lastModified:timestamp,partitionColumns:array<string>,numFiles:bigint,sizeInBytes:bigint,properties:map<string,string>,minReaderVersion:int,minWriterVersion:int>'

def get_delta_detail(db_name, table_name):
  res = {
    'exception': None
    ,'db_name': db_name
    ,'table_name': table_name
  }
  
  try:
    res.update(**spark.sql(f"describe detail {db_name}.{table_name}").first().asDict())
    return res
  except Exception as e:
    res['exception'] = str(e)
    return res

# COMMAND ----------

# DBTITLE 1,Run the actual detail metadata export across all delta_tables 
delta_detail_tasks = [
  delayed(get_delta_detail)(x['db_name'], x['table_name'])
  for x in delta_tables
]

delta_details = Parallel(n_jobs=16, backend="threading", verbose=100)(delta_detail_tasks)

df = spark.createDataFrame(delta_details, get_delta_detail_schema())
df.write.format('delta').mode('overwrite').option('mergeSchema', 'true').save(PathRegistry.delta_info_export_bronze_path)

# COMMAND ----------

# DBTITLE 1,Display the results for verfication purpose
# MAGIC %sql
# MAGIC 
# MAGIC select *
# MAGIC from delta.`${PathRegistry.delta_info_export_bronze_path}`

# COMMAND ----------


