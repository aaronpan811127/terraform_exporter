# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW bronze_latest AS
# MAGIC select 
# MAGIC   *
# MAGIC from delta.`/mnt/raw_gcss_raw/hive-metastore/bronze`
# MAGIC where timestamp = (select max(timestamp) from delta.`/mnt/raw_gcss_raw/hive-metastore/bronze`)
# MAGIC and describe_detail['Type'] <> 'VIEW';
# MAGIC 
# MAGIC select count(1)
# MAGIC from bronze_latest

# COMMAND ----------

# DBTITLE 1,udf to parametrize db, table name and table location
import pyspark.sql.functions as F

def get_table_columns(describe_exteneded):
  res = {
    'columns': []
    ,'partitions': []
    ,'details': {}
  }
  
  current = 'columns'
  
  for idx, r in enumerate(describe_exteneded):
    if r.col_name == '# Partition Information':
      current = 'partitions'
      continue
    elif r.col_name == '# Detailed Table Information':
      current = 'details'
      continue
      
    if current == 'columns':
      if r.col_name:
        res['columns'].append({ 'col_name': r.col_name, 'data_type': r.data_type, 'comment': r.comment })
  
    if current == 'partitions':
      if r.col_name and r.col_name[0] != '#':
        res['partitions'].append({ 'col_name': r.col_name, 'data_type': r.data_type })
        
    if current == 'details':
      if r.col_name:
        res['details'][r.col_name] = r.data_type

  return res

get_table_columns_udf = udf(get_table_columns, """
  struct<
    columns:array<struct<col_name:string,data_type:string,comment:string>>
    ,partitions:array<struct<col_name:string,data_type:string>>
    ,details:map<string, string>
  >""")

def get_create_statement_template(catalog_name, db_name, table_name, describe_detail, createtab_stmt, parametrize_name, parametrize_location, parametrize_managed_location):
  if not describe_detail:
    return None

  is_managed = describe_detail['Type'] == 'MANAGED'
  is_view = describe_detail['Type'] == 'VIEW'

  if is_view:
    return None

  location = describe_detail['Location']

  if not location:
    return None

  if not createtab_stmt:
    return None

  create_table_line = [ f"CREATE TABLE {db_name}.{table_name} (", f"CREATE TABLE {catalog_name}.{db_name}.{table_name} (" ]
  create_external_table_line = [ f"CREATE EXTERNAL TABLE {db_name}.{table_name} (", f"CREATE EXTERNAL TABLE {catalog_name}.{db_name}.{table_name} (" ]
  location_line = f"LOCATION '{location}'"

  new_lines = []
  location_done = False
  create_table_done = False

  for x in createtab_stmt.split('\n'):
    x = x.replace("{", "{{").replace("}", "}}")
    if x in create_table_line and parametrize_name:
      new_lines.append("CREATE TABLE {db_name}.{table_name} (")
      create_table_done = True
    elif x in create_external_table_line and parametrize_location:
      new_lines.append("CREATE EXTERNAL TABLE {db_name}.{table_name} (")
      create_table_done = True
    elif x == location_line and parametrize_location:
      new_lines.append("LOCATION '{location}'")
      location_done = True
    elif x:
      new_lines.append(x)

  if not location_done and is_managed and parametrize_managed_location:
    new_lines.append("LOCATION '{location}'")
    location_done = True

  if not create_table_done:
    return None

  if (not is_managed or parametrize_managed_location) and not  location_done:
    return None

  return "\n".join(new_lines)
  
get_create_statement_template_udf = udf(get_create_statement_template)

# COMMAND ----------

# DBTITLE 1,Post Processing
df = table('bronze_latest') \
  .drop('describe_detail') \
  .withColumn('_details', get_table_columns_udf(F.col('describe_extended'))) \
  .withColumn('table_columns', F.col('_details.columns')) \
  .withColumn('table_partitions', F.col('_details.partitions')) \
  .withColumn('table_details', F.col('_details.details')) \
  .withColumn('is_hive_serde_backend', F.expr('table_details["Provider"] == "hive"')) \
  .drop('_details') \
  .withColumn('createtab_stmt_template', get_create_statement_template_udf(
    F.col('catalog_name')
    ,F.col('db_name')
    ,F.col('table_name')
    ,F.col('table_details')
    ,F.col('createtab_stmt')
    ,F.lit(True) #parametrize_name
    ,F.lit(True) #parametrize_location
    ,F.lit(True) #parametrize_managed_location
  )) \
.withColumn('createtab_stmt_serde_template', get_create_statement_template_udf(
    F.col('catalog_name')
    ,F.col('db_name')
    ,F.col('table_name')
    ,F.col('table_details')
    ,F.col('createtab_stmt_serde')
    ,F.lit(True) #parametrize_name
    ,F.lit(True) #parametrize_location
    ,F.lit(True) #parametrize_managed_location
  )) \

df.createOrReplaceTempView('silver_latest')
df.write.format('delta').mode('overwrite').option('overwriteSchema', 'true').save('/migration/hive-metastore/silver')

display(df)

# COMMAND ----------

# MAGIC %fs ls /migration/hive-metastore/

# COMMAND ----------

# MAGIC %sql
# MAGIC 
# MAGIC select *
# MAGIC from silver_latest
# MAGIC where db_name = 'gcss_raw_prod'

# COMMAND ----------

if record.table_partitions:
  table_partitioned_by_str = ", ".join(r.col_name for r in record.table_partitions)
  table_partitioned_by_str = "PARTITIONED BY (" + table_partitioned_by_str + ")"
else:
  table_partitioned_by_str = ''
  
table_partitioned_by_str

# COMMAND ----------

db_name = record.db_name
table_name = record.table_name

# COMMAND ----------

table_columns_str = ",\n".join([
  f"  {r['col_name']} {r['data_type'].upper()}"
  for r in record.table_columns
]) 

print(table_columns_str)

# COMMAND ----------

table_data_format_str = { 
  'org.rassee.omniture.hadoop.mapred.OmnitureDataFileInputFormat': 'CSV'
  ,'org.apache.hadoop.mapred.TextInputFormat': 'CSV'
  ,'org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat': 'PARQUET'
  ,'org.apache.hadoop.hive.ql.io.orc.OrcInputFormat': 'ORC'
  ,'org.apache.hadoop.hive.ql.io.avro.AvroContainerInputFormat': 'AVRO'
}.get(record.table_details['InputFormat'], '<UNKNOWN>')

# COMMAND ----------

table_options_str = "<options to do>"
table_location_str = "<table_location_str>"
table_comment_str = "<table_comment_str>"
table_properties = "<table_properties>"

# COMMAND ----------

create_table_string = f"""
CREATE TABLE {db_name}.{table_name} (
{table_columns_str})
USING {table_data_format_str}
{table_partitioned_by_str}
{table_options_str}
{table_location_str}
{table_comment_str}
{table_properties}
"""

print(create_table_string)

# COMMAND ----------

#gcss_raw_prod.rkstves_part -> dbfs:/mnt/datalake-prod/raw/gcss/data/RKSTVES_PART
#
#gen1_gcss_raw_prod.rkstves_part -> dbfs:/mnt/gen1-dry-run/datalake-prod/raw/gcss/data/RKSTVES_PART
#gen2_gcss_raw_prod.rkstves_part -> dbfs:/mnt/gen2-dry-run/datalake-prod/raw/gcss/data/RKSTVES_PART

# COMMAND ----------

# DBTITLE 1,Defects
df_defects = df.filter(
  F.coalesce(F.col('createtab_stmt'), F.col('createtab_stmt_serde')).isNull() | 
  F.col('createtab_stmt_template').isNull() |
  F.col('exception').isNotNull()
)

display(df_defects)

# COMMAND ----------

# MAGIC %sql
# MAGIC 
# MAGIC select *
# MAGIC from raw_latest

# COMMAND ----------


