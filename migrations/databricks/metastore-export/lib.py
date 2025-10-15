# Databricks notebook source
from datetime import datetime
import pyspark.sql.functions as F
from joblib import Parallel, delayed

class MetastoreExporter:
  @classmethod
  def get_catalog_table_info(cls, db_thread_count=1, table_thread_count=32):
    list_of_tasks = [
      delayed(cls.get_database_table_info)(d.databaseName, table_thread_count)
      for d in spark.sql('show databases').collect()
    ]
    
    ret = []
    
    for db_tables in Parallel(n_jobs=db_thread_count, backend="threading", verbose=100)(list_of_tasks):
      ret.extend(db_tables)
    
    return ret
  
  @classmethod
  def get_current_catalog(cls):
    try:
      return spark.catalog.currentCatalog()
    except:
      return "spark_catalog"
  
  @classmethod
  def get_database_table_info(cls, db_name, thread_count=32):
    list_of_tasks = [
      delayed(cls.get_table_info)(t.database, t.tableName)
      for t in spark.sql(f'show tables in {db_name}').collect()
    ]
    
    return Parallel(n_jobs=thread_count, backend="threading", verbose=100)(list_of_tasks)
  
  @classmethod
  def _get_table_describe_extended(cls, db_name, table_name):
    rows = [
        { 'idx': idx, 'col_name': r.col_name, 'data_type': r.data_type, 'comment': r.comment }
        for idx, r in enumerate(spark.sql(f'describe extended {db_name}.{table_name}').collect())
      ]
    
    describe_detail = {}
    marker_found = False

    for r in rows:
      if r['col_name'] == '# Detailed Table Information':
        marker_found = True
        continue

      if marker_found:
        describe_detail[r['col_name']] = r['data_type']

    return rows, describe_detail

  @classmethod
  def get_table_info(cls, db_name, table_name):
    ret = { 'catalog_name': cls.get_current_catalog(), 'db_name': db_name, 'table_name': table_name, 'spark_version': spark.version }
    
    try:
      ret['describe_extended'], ret['describe_detail'] = cls._get_table_describe_extended(db_name, table_name)
      
      #serde can fail
      try:
        ret['createtab_stmt_serde'] = spark.sql(f"SHOW CREATE TABLE {db_name}.{table_name} as SERDE").first()['createtab_stmt']
      except:
        ret['createtab_stmt_serde'] = None
        pass
    
      #normal can fail
      try:
        ret['createtab_stmt'] = spark.sql(f"SHOW CREATE TABLE {db_name}.{table_name}").first()['createtab_stmt']
      except:
        ret['createtab_stmt'] = None
        
        #both cannot fail
        if not ret['createtab_stmt_serde']:
          raise
      
      ret['exception'] = None
      return ret
    except Exception as e:
      ret['exception'] = str(e)
      return ret
    
  @classmethod
  def convert_to_spark_df(cls, table_info):
    if isinstance(table_info, dict):
      table_info = [ table_info ]
      
    describe_extended_schema = 'array<struct<idx:long,col_name:string,data_type:string,comment:string>>'
    df = spark.createDataFrame(table_info, f'spark_version:string,catalog_name:string,db_name:string,table_name:string,describe_extended:{describe_extended_schema},describe_detail:map<string, string>,createtab_stmt:string,createtab_stmt_serde:string,exception:string')
    
    return df
    
  @classmethod
  def save_database_table_info_to_disk(cls, db_name, path, timestamp=None):
    timestamp = timestamp or datetime.now()

    info = cls.get_database_table_info(db_name)
    df = cls \
      .convert_to_spark_df(info) \
      .withColumn('timestamp', F.lit(timestamp))

    retry_count = 0
    
    while True:
      try:
        return df.write.format('delta').mode('append').option('mergeSchema', 'true').save(path)
      except:
        retry_count += 1
        if retry_count >= 5:
          raise

# COMMAND ----------


