# Databricks notebook source
# MAGIC %run ../common

# COMMAND ----------

#override the paths to point to extracts from different enviroment
#comment out if you already are running it on enviroment where data was extracted from
PathRegistry._register_migration_stg_path('metastore_export_bronze_path', 'metastore-export/bronze', org_id='368994558150296', mount_root='/mnt/databricks-automation-exports-prod')
PathRegistry._print()

# COMMAND ----------



# COMMAND ----------



# COMMAND ----------



# COMMAND ----------



# COMMAND ----------



# COMMAND ----------



# COMMAND ----------

# MAGIC %sql
# MAGIC 
# MAGIC select *
# MAGIC from delta.`/mnt/databricks-automation-exports-prod/368994558150296//metastore-export/bronze`
# MAGIC where table_name = 'google_big_query'

# COMMAND ----------

# MAGIC %fs mounts

# COMMAND ----------

# MAGIC %md # Summary

# COMMAND ----------

# DBTITLE 1,brakedown of convertability by serde type
# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW hive_serde_types
# MAGIC AS
# MAGIC select
# MAGIC   describe_detail['Provider'] as provider
# MAGIC   ,schema_error
# MAGIC   ,describe_detail['InputFormat'] as input_format
# MAGIC   ,describe_detail['OutputFormat'] as output_format
# MAGIC   ,describe_detail['Serde Library'] as serde_lib
# MAGIC   ,describe_detail['Storage Properties'] as storage_properties
# MAGIC   ,describe_detail['Type'] as table_type
# MAGIC   ,count(1) as cnt
# MAGIC   ,collect_list(struct(db_name, table_name, describe_extended, describe_detail, createtab_stmt, createtab_stmt_serde, exception)) as records
# MAGIC from hmsdump
# MAGIC group by 1, 2, 3, 4, 5, 6, 7
# MAGIC order by 1, 2, 3, 4, 5, 6, 7;
# MAGIC 
# MAGIC SELECT * EXCEPT (records) FROM hive_serde_types

# COMMAND ----------

# MAGIC %sql 
# MAGIC select * 
# MAGIC from hmsdump
# MAGIC where table_name = 'google_big_query'

# COMMAND ----------

spark.conf.get('spark.redaction.regex')

# COMMAND ----------

spark.conf.set('spark.sql.redaction.options.regex', '(?i)secret')

# COMMAND ----------

# MAGIC %sql describe extended googlebq_raw_prod.google_big_query

# COMMAND ----------

# MAGIC %sql select * from googlebq_raw_prod.google_big_query limit 1

# COMMAND ----------

# MAGIC %sql
# MAGIC 
# MAGIC show create table googlebq_raw_prod.google_big_query

# COMMAND ----------

CREATE EXTERNAL TABLE `googlebq_raw_prod`.`google_big_query`(...)
PARTITIONED BY (`date_part` STRING)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.avro.AvroSerDe'
WITH SERDEPROPERTIES (
  'serialization.format' = '1'
)
STORED AS
  INPUTFORMAT 'org.apache.hadoop.hive.ql.io.avro.AvroContainerInputFormat'
  OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.avro.AvroContainerOutputFormat'
LOCATION 'dbfs:/mnt/datalake-prod/raw/google_bq/data/google_big_query'
TBLPROPERTIES (
  'transient_lastDdlTime' = '1671010930',
  'avro.schema.url' = '/mnt/datalake-prod/cleansed/google_bq/schema/google_big_query_incremental'
)

# COMMAND ----------

# MAGIC %md # Table examples by category

# COMMAND ----------

# DBTITLE 1,Sample 3 records of each type
# MAGIC %sql
# MAGIC 
# MAGIC CREATE OR REPLACE TEMP VIEW hive_serde_types_samples
# MAGIC AS
# MAGIC select 
# MAGIC   * EXCEPT(records)
# MAGIC   ,inline(slice(records, 1, 3))
# MAGIC from hive_serde_types;
# MAGIC 
# MAGIC SELECT * FROM hive_serde_types_samples

# COMMAND ----------

# DBTITLE 1,non convertable
# MAGIC %sql
# MAGIC 
# MAGIC select * EXCEPT (describe_extended)
# MAGIC from hive_serde_types_samples
# MAGIC where createtab_stmt_serde is not null and createtab_stmt is null

# COMMAND ----------

# DBTITLE 1,native spark
# MAGIC %sql
# MAGIC 
# MAGIC select * EXCEPT (describe_extended)
# MAGIC from hmsdump
# MAGIC where createtab_stmt_serde is null and createtab_stmt is not null
# MAGIC order by db_name, table_name
# MAGIC limit 5

# COMMAND ----------

# DBTITLE 1,serde convertable
# MAGIC %sql
# MAGIC 
# MAGIC select * EXCEPT (describe_extended)
# MAGIC from hive_serde_types_samples
# MAGIC where createtab_stmt_serde is not null and createtab_stmt is not null

# COMMAND ----------

# DBTITLE 1,error
# MAGIC %sql
# MAGIC 
# MAGIC select *
# MAGIC from hmsdump
# MAGIC where createtab_stmt_serde is null and createtab_stmt is null
# MAGIC order by db_name, table_name
# MAGIC limit 5

# COMMAND ----------

# https://github.com/msukmanowsky/omniture-data-tools

# COMMAND ----------


