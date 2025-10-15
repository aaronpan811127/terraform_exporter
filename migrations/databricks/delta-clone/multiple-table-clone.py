# Databricks notebook source
# DBTITLE 1,Import helper code
# MAGIC %run ./lib

# COMMAND ----------

# MAGIC %run ../common

# COMMAND ----------

#override the paths to point to extracts from different enviroment
#comment out if you already are running it on enviroment where data was extracted from
PathRegistry._register_migration_stg_path('metastore_export_bronze_path', 'metastore-export/bronze', org_id='368994558150296', mount_root='/mnt/databricks-automation-exports-prod')
PathRegistry._print()

# COMMAND ----------

# DBTITLE 1,Define list of multiple tables to clone
#delta tables to clone list
#feel free to define any other query returning src_location and dst_location locations columns
clone_options_df = spark.sql(f"""
select distinct
  t.db_name
  ,t.table_name
  ,t.describe_detail['Location'] as src_location
  ,replace(t.describe_detail['Location'], 'dbfs:/', '{PathRegistry.dbfs_delta_clone_data_path}/') as dst_location
  ,d.numFiles as num_files
  ,d.sizeInBytes as size_bytes
  ,round(d.sizeInBytes/1024/1024/1024, 2) as size_gb
from delta.`{PathRegistry.metastore_export_bronze_path}` as t
left join delta.`{PathRegistry.delta_info_export_bronze_path}` as d
on t.db_name = d.db_name
and t.table_name = d.table_name
where describe_detail['Provider'] == 'delta'
and describe_detail['Type'] = 'MANAGED'
and describe_detail['Location'] not like 'dbfs:/mnt/%'
order by 1, 2
""")

#this can be assigned manually if manual list is needed
copy_options = clone_options_df \
  .select('src_location', 'dst_location') \
  .distinct() \
  .collect()

display(clone_options_df)

# COMMAND ----------

copy_options = [
  { 'src_location': path1, 'dst_location': path2 }
  ,{ 'src_location': path3, 'dst_location': path4 }
]

# COMMAND ----------

# DBTITLE 1,Run actual multi table cloning
#copy_options will contain list of tables to clone
clone_tasks = [
  delayed(clone_or_sync_table)(src_location=r['src_location'], dst_location=r['dst_location'])
  for r in copy_options
]

#using 8 threads, probably worth having 4x threads the cores on the cluster
clone_results = Parallel(n_jobs=8, backend="threading", verbose=100)(clone_tasks)

#once cloning finishes, save results to delta table
df = spark.createDataFrame(clone_results, get_clone_table_schema())
df.write.format('delta').mode('append').option('mergeSchema', 'true').save(PathRegistry.dbfs_delta_clone_summary_path)

# COMMAND ----------

# MAGIC %sql
# MAGIC 
# MAGIC select *
# MAGIC from delta.`${PathRegistry.dbfs_delta_clone_summary_path}`

# COMMAND ----------

# DBTITLE 1,Volume of clones data stats
# MAGIC %sql
# MAGIC 
# MAGIC select round(sum(copied_files_size)/1024/1024/1024, 2) as copied_gb, sum(num_copied_files) as copied_files
# MAGIC from delta.`${PathRegistry.dbfs_delta_clone_summary_path}`
