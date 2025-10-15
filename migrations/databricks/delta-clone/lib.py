# Databricks notebook source
# DBTITLE 1,define code doing cloning
import pyspark.sql.functions as F
from joblib import Parallel, delayed
from datetime import datetime

def get_clone_table_schema():
  return 'struct<src_location:string,dst_location:string,exception:string,source_table_size:bigint,source_num_of_files:bigint,num_removed_files:bigint,num_copied_files:bigint,removed_files_size:bigint,copied_files_size:bigint,clone_start_ts:timestamp,clone_end_ts:timestamp>'

def clone_or_sync_table(src_location, dst_location):
  clone_script = f"CREATE OR REPLACE TABLE delta.`{dst_location}` DEEP CLONE delta.`{src_location}`"

  res = {
    'src_location': src_location
    ,'dst_location': dst_location
    ,'exception': None
    ,'clone_start_ts': datetime.now()
  }
  
  try:
    df = spark.sql(clone_script)
    res.update(**df.first().asDict())
  except Exception as e:
    res['exception'] = str(e)
    
  res['clone_end_ts'] = datetime.now()
  return res
