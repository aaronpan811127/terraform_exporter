# Databricks notebook source
# MAGIC %md # VERY WIP

# COMMAND ----------

# MAGIC %run ../common

# COMMAND ----------

#override the paths to point to extracts from different enviroment
#comment out if you already are running it on enviroment where data was extracted from
PathRegistry._register_migration_stg_path('metastore_export_bronze_path', 'metastore-export/bronze', org_id='368994558150296', mount_root='/mnt/databricks-automation-exports-prod')
PathRegistry._print()

# COMMAND ----------

# MAGIC %sql
# MAGIC 
# MAGIC CREATE OR REPLACE TEMP VIEW bronze_export AS
# MAGIC select 
# MAGIC   *
# MAGIC from delta.`${PathRegistry.metastore_export_bronze_path}`;
# MAGIC 
# MAGIC select * from bronze_export

# COMMAND ----------

# MAGIC %sql
# MAGIC 
# MAGIC CREATE OR REPLACE TEMP VIEW latest_per_db AS
# MAGIC select 
# MAGIC   spark_version, db_name, max(timestamp) as timestamp
# MAGIC from bronze_export
# MAGIC where spark_version is not null
# MAGIC group by spark_version, db_name;
# MAGIC 
# MAGIC select * from latest_per_db

# COMMAND ----------

# MAGIC %sql
# MAGIC 
# MAGIC CREATE OR REPLACE TEMP VIEW bronze_latest_export AS
# MAGIC select 
# MAGIC   a.*
# MAGIC   ,case 
# MAGIC     when createtab_stmt_serde like '%error_error_error_error_error_error_error%' then TRUE
# MAGIC     when createtab_stmt like '%error_error_error_error_error_error_error%' then TRUE
# MAGIC     ELSE FALSE
# MAGIC   END schema_error
# MAGIC from delta.`${PathRegistry.metastore_export_bronze_path}` as a
# MAGIC join latest_per_db as m
# MAGIC on m.spark_version = a.spark_version
# MAGIC and m.db_name = a.db_name
# MAGIC and m.timestamp = a.timestamp;
# MAGIC 
# MAGIC select * from bronze_latest_export

# COMMAND ----------

# MAGIC %sql
# MAGIC 
# MAGIC CREATE OR REPLACE TEMP VIEW bronze_latest_tables AS
# MAGIC select distinct catalog_name, db_name, table_name 
# MAGIC from bronze_latest_export;
# MAGIC 
# MAGIC select * from bronze_latest_tables

# COMMAND ----------

# MAGIC %sql
# MAGIC 
# MAGIC CREATE OR REPLACE TEMP VIEW bronze_latest_best_match_detail AS
# MAGIC select 
# MAGIC   t.catalog_name
# MAGIC   ,t.db_name
# MAGIC   ,t.table_name
# MAGIC   ,case 
# MAGIC     when r10_3.table_name is not null then struct(r10_3.*) 
# MAGIC     when r6_4.table_name is not null then struct(r6_4.*) 
# MAGIC     else null
# MAGIC    end as best_match
# MAGIC   ,struct(r10_3.*) as r10_3
# MAGIC   ,struct(r6_4.*) as r6_4
# MAGIC from bronze_latest_tables as t
# MAGIC left join bronze_latest_export as r10_3
# MAGIC on r10_3.catalog_name = t.catalog_name
# MAGIC and r10_3.db_name = t.db_name
# MAGIC and r10_3.table_name = t.table_name
# MAGIC and r10_3.spark_version = '3.3.0'
# MAGIC and r10_3.schema_error = 0
# MAGIC left join bronze_latest_export as r6_4
# MAGIC on r6_4.catalog_name = t.catalog_name
# MAGIC and r6_4.db_name = t.db_name
# MAGIC and r6_4.table_name = t.table_name
# MAGIC and r6_4.spark_version = '2.4.5'
# MAGIC and r6_4.schema_error = 0;
# MAGIC 
# MAGIC select * from bronze_latest_best_match_detail

# COMMAND ----------

# MAGIC %sql
# MAGIC 
# MAGIC CREATE OR REPLACE TEMP VIEW best_match AS
# MAGIC select 
# MAGIC   catalog_name
# MAGIC   ,db_name
# MAGIC   ,table_name
# MAGIC   ,lower(best_match.describe_detail['Type']) as object_type
# MAGIC   ,lower(best_match.describe_detail['Provider']) as object_provider
# MAGIC   ,best_match.spark_version
# MAGIC   ,best_match.describe_extended
# MAGIC   ,best_match.describe_detail
# MAGIC   ,best_match.createtab_stmt
# MAGIC   ,best_match.createtab_stmt_serde
# MAGIC   ,best_match.exception
# MAGIC   ,best_match.timestamp
# MAGIC   ,best_match.schema_error
# MAGIC from bronze_latest_best_match_detail;
# MAGIC 
# MAGIC select * from best_match

# COMMAND ----------

test_strings = [
  """CREATE EXTERNAL TABLE `sfdc_raw_prod`.`survey_initial`(`id` STRING COMMENT '', some stuff here)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.avro.AvroSerDe'
WITH SERDEPROPERTIES (
  'serialization.format' = '1'
)
STORED AS
  INPUTFORMAT 'org.apache.hadoop.hive.ql.io.avro.AvroContainerInputFormat'
  OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.avro.AvroContainerOutputFormat'
LOCATION 'dbfs:/mnt/datalake_raw_sfdc/initial/survey'
TBLPROPERTIES (
  'transient_lastDdlTime' = '1586784822'
)
  """
  ,"""CREATE TABLE gcss_raw_prod.cont_announce_receiver_prop (
  source_txn_commit STRING,
  source_txn_type STRING,
  source_file_name STRING,
  source_txn_csn STRING,
  source_txn_rsn STRING,
  fk_cont_announce_receiver STRING,
  instance_id STRING,
  create_time STRING,
  fk_cont_announce_prop_def STRING,
  create_user STRING,
  value_boolean STRING,
  update_time STRING,
  update_user STRING,
  date_part STRING)
USING text
PARTITIONED BY (date_part)
LOCATION 'dbfs:/mnt/datalake_raw_gcss/data/CONT_ANNOUNCE_RECEIVER_PROP'
TBLPROPERTIES (
  'transient_lastDdlTime' = '1669885609')
  """
  ,"""CREATE EXTERNAL TABLE gcss_raw_prod.cont_announce_receiver_prop (
  source_txn_commit STRING,
  source_txn_type STRING,
  source_file_name STRING,
  source_txn_csn STRING,
  source_txn_rsn STRING,
  fk_cont_announce_receiver STRING,
  instance_id STRING,
  create_time STRING,
  fk_cont_announce_prop_def STRING,
  create_user STRING,
  value_boolean STRING,
  update_time STRING,
  update_user STRING)
PARTITIONED BY (date_part STRING)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'
WITH SERDEPROPERTIES (
  'field.delim' = '',
  'serialization.format' = '')
STORED AS
  INPUTFORMAT 'org.apache.hadoop.mapred.TextInputFormat'
  OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat'
LOCATION 'dbfs:/mnt/datalake_raw_gcss/data/CONT_ANNOUNCE_RECEIVER_PROP'
TBLPROPERTIES (
  'transient_lastDdlTime' = '1669885609')
  """
]

# COMMAND ----------

# DBTITLE 1,udf to parametrize db, table name and table location
import pyspark.sql.functions as F
import re

def get_table_columns(describe_exteneded):
  if not describe_exteneded:
    return None
  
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

def get_create_statement_template(describe_detail, createtab_stmt, parametrize_managed_location):
  if not describe_detail:
    return None

  is_managed = describe_detail['Type'] == 'MANAGED'

  if not createtab_stmt:
    return None
  
  replace_patterns = [
    (r"CREATE (EXTERNAL )?(TABLE|VIEW) `?(.*)`?\.`?(.*)`?\s*\(", "CREATE \\1 \\2 {db_name}.{table_name} (")
    ,(r"LOCATION '(.*)'", "LOCATION '{location}'")
  ]

  template = createtab_stmt

  for regex, subst in replace_patterns:
    template = re.sub(regex, subst, template, 0, re.MULTILINE)
    
  if is_managed and parametrize_managed_location:
    template += "\nLOCATION '{location}'"
    
  return template
  
get_create_statement_template_udf = udf(get_create_statement_template)

# COMMAND ----------

# MAGIC %sql
# MAGIC 
# MAGIC select *
# MAGIC from best_match

# COMMAND ----------

# DBTITLE 1,Post Processing
df = table('best_match') \
  .drop('describe_detail') \
  .withColumn('_details', get_table_columns_udf(F.col('describe_extended'))) \
  .withColumn('table_columns', F.col('_details.columns')) \
  .withColumn('table_partitions', F.col('_details.partitions')) \
  .withColumn('table_details', F.col('_details.details')) \
  .drop('_details') \
  .withColumn('createtab_stmt_template', get_create_statement_template_udf(
    F.col('table_details')
    ,F.col('createtab_stmt')
    ,F.lit(True)
  )) \
  .withColumn('createtab_stmt_serde_template', get_create_statement_template_udf(
      F.col('table_details')
      ,F.col('createtab_stmt_serde')
      ,F.lit(True)
    )) \
  .withColumn('effective_createtab_stmt', F.expr("""
    case 
      when spark_version like '3.%' and object_provider == 'hive' then createtab_stmt_serde
      else createtab_stmt
    end""")) \
  .withColumn('effective_createtab_stmt_template', F.expr("""
    case 
      when spark_version like '3.%' and object_provider == 'hive' then createtab_stmt_serde_template
      else createtab_stmt_template
    end""")) \
  .withColumn('template_error', F.col('exception').isNotNull() | F.col('schema_error') \
    | F.col('effective_createtab_stmt').isNull() | F.col('effective_createtab_stmt_template').isNull())

df.createOrReplaceTempView('silver_latest')
df.write.format('delta').mode('overwrite').option('overwriteSchema', 'true').save(PathRegistry.metastore_export_silver_path)

display(df)

# COMMAND ----------

# MAGIC %sql
# MAGIC 
# MAGIC select 
# MAGIC   template_error
# MAGIC   ,db_name
# MAGIC   ,table_name
# MAGIC   ,object_type
# MAGIC   ,object_provider
# MAGIC   ,spark_version
# MAGIC   ,table_details['Location'] as data_location
# MAGIC   ,effective_createtab_stmt
# MAGIC   ,effective_createtab_stmt_template
# MAGIC from delta.`${PathRegistry.metastore_export_silver_path}`

# COMMAND ----------

# MAGIC %sql
# MAGIC 
# MAGIC select *
# MAGIC from delta.`${PathRegistry.metastore_export_silver_path}`
# MAGIC where template_error = 1

# COMMAND ----------


