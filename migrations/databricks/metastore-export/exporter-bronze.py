# Databricks notebook source
# MAGIC %run ./lib

# COMMAND ----------

# MAGIC %run ../common

# COMMAND ----------

# DBTITLE 1,Dump delta table location
dump_database_table_path = PathRegistry.metastore_export_bronze_path
dump_database_table_path

# COMMAND ----------

#create empty table if does not exist
df = spark.createDataFrame([], 'db_name:string')
df.write.format('delta').mode('append').option('mergeSchema', 'true').save(dump_database_table_path)

# COMMAND ----------

# DBTITLE 1,Get list of databases to dump, adjust to filter if not all databases are needed
databases = [ r.name for r in spark.catalog.listDatabases() ]

#filter specific names
databases = [ 'googlebq_raw_prod', 'gcss_raw_prod', 'sfdc_raw_prod' ]

#only take 10 for testing
#databases = databases[:2]

#these databases will be dumped, you can asign here static list of dbs to dump, or make a static list
print("Databases metadata that will be dumped:", databases)

# COMMAND ----------

# DBTITLE 1,This can take a while, 64 to threads will be dumping the CREATE TABLE statements
timestamp = datetime.now()

Parallel(n_jobs=64, backend="threading", verbose=100)(
  delayed(MetastoreExporter.save_database_table_info_to_disk)(db_name, dump_database_table_path, timestamp)
  for db_name in databases
 )

# COMMAND ----------

# DBTITLE 1,Once download is done, optimize the table so we don't have 1 file per 1 db
display(spark.sql(f"optimize delta.`{dump_database_table_path}`"))

# COMMAND ----------

display(spark.sql(f"vacuum delta.`{dump_database_table_path}`"))

# COMMAND ----------

display(spark.sql(f"describe history delta.`{dump_database_table_path}`"))

# COMMAND ----------

# DBTITLE 1,Show output
display(spark.read.load(dump_database_table_path).filter('spark_version is not null'))

# COMMAND ----------

display(
  spark.read.load(dump_database_table_path).filter('exception is not null').select('db_name', 'table_name', 'exception')
)

# COMMAND ----------


