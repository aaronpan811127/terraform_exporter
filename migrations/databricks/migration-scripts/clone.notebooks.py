# Databricks notebook source
# MAGIC %run ./cli-lib

# COMMAND ----------

# MAGIC %run ../common

# COMMAND ----------

# MAGIC %md ## Auth

# COMMAND ----------

# DBTITLE 1,Source workspace connection
#source security
#TODO: dapi tokens and source urls should be held in KV...
#. dev: https://adb-3183148246676839.19.azuredatabricks.net
#. prd: https://adb-368994558150296.16.azuredatabricks.net
s_api = s_api = DatabricksAPI.from_azure_interactive_login("05d75c05-fa1a-42e7-9cf1-eb416c396f2d", "https://adb-368994558150296.16.azuredatabricks.net")

# COMMAND ----------

# DBTITLE 1,Target workspace connection
t_api = DatabricksAPI.from_notebook_context()

# COMMAND ----------

# MAGIC %md ## Define which folders to clone

# COMMAND ----------

#list of folders to copy on subfolder, by subfoler level
#if not mentioned here, folders will be copied directly
detail_folders = set([ '/', '/Repos', '/Users',  ])

#list of folder to not copy
exclude_list = set(['/Repos', '/Users', '/Shared', '/gtest', '/gtest2', '/gtest3'])

#build effective list of all folders that will be copied
to_copy = []

for d in detail_folders:
  if d in exclude_list:
    continue
    
  to_copy.extend([
    p['path'] 
    for p in s_api.workspace_service.list(d).get('objects', [])
    if p['path'] not in detail_folders and p['path'] not in exclude_list
  ])

to_copy = sorted(to_copy)
  
print("source folder copy:")
for f in to_copy:
  print(f)

# COMMAND ----------

# MAGIC %md ## Download workspace contents into delta table

# COMMAND ----------

# DBTITLE 1,Truncate export checkpoint location  - delta table containing all downloaded folders
#create new clone - export checkpoint
cloned_checkpoint_schema = 'ts:timestamp,workspace_url:string,path:string,content:string,file_type:string'
df = spark.createDataFrame([], cloned_checkpoint_schema)
df.write.format('delta').mode('overwrite').option('mergeSchema', 'true').save(PathRegistry.workspace_clone_export_checkpoint_path)

# COMMAND ----------

# DBTITLE 1,export not yet downloaded folders into delta table
from datetime import datetime
from joblib import Parallel, delayed

def export_folder_to_checkpoint(api, path):
  print("exporting:", path)
  x = api.workspace_service.export_workspace(path, format='source')
  df = spark.createDataFrame([ [ datetime.now(), api.api_client.url, path, x['content'], x['file_type'] ] ], cloned_checkpoint_schema)
  df.write.format('delta').mode('append').save(PathRegistry.workspace_clone_export_checkpoint_path)

# downloading is indepmpotent, only not yet downloaded folders will be pulled from the source
already_exported_paths = set(
  r.path
  for r in spark.sql(f"""
    select distinct path 
    from delta.`{PathRegistry.workspace_clone_export_checkpoint_path}`
    where workspace_url = '{s_api.api_client.url}'
  """).collect()
  )

export_tasks = [
  delayed(export_folder_to_checkpoint)(s_api, path)
  for path in to_copy
  if path not in already_exported_paths
]

#execute one for test
#export_folder_to_checkpoint(s_api, '/AFLS')

#execute all
Parallel(n_jobs=8, backend="threading", verbose=100)(export_tasks)

# COMMAND ----------

# MAGIC %sql
# MAGIC 
# MAGIC select ts, workspace_url, path, file_type, len(content)
# MAGIC from delta.`${PathRegistry.workspace_clone_export_checkpoint_path}`

# COMMAND ----------

# MAGIC %md ## Importing to target workspace

# COMMAND ----------

# DBTITLE 1,Truncate implort checkpoint location  - delta table containing all uploaded folders
#create new clone - import checkpoint
cloned_checkpoint_schema = 'ts:timestamp,workspace_url:string,path:string,content:string,file_type:string'
df = spark.createDataFrame([], cloned_checkpoint_schema)
df.write.format('delta').mode('overwrite').option('mergeSchema', 'true').save(PathRegistry.workspace_clone_import_checkpoint_path)

# COMMAND ----------

# MAGIC %sql
# MAGIC 
# MAGIC select ts, workspace_url, path, file_type, len(content)
# MAGIC from delta.`${PathRegistry.workspace_clone_import_checkpoint_path}`

# COMMAND ----------

from datetime import datetime
from joblib import Parallel, delayed

def import_content(api, path, content, file_type, dry_run=False):
  print("imporintg:", path)
  if api.workspace_service.exists(path):
    print("  target path already exists, deleting:", path)
    if not dry_run:
      api.workspace_service.delete(path, recursive=True)

  if not dry_run:
    api.workspace_service.import_workspace(path=path, content=content, format=file_type)

    df = spark.createDataFrame([ [ datetime.now(), api.api_client.url, path, content, file_type ] ], cloned_checkpoint_schema)
    df.write.format('delta').mode('append').save(PathRegistry.workspace_clone_import_checkpoint_path)

# COMMAND ----------

#only import ones that are not imported yet, and not in the import checkpoint
to_import_records = spark.sql(f"""
  select e.path, e.content, e.file_type
  from delta.`{PathRegistry.workspace_clone_export_checkpoint_path}` as e
  left anti join delta.`{PathRegistry.workspace_clone_import_checkpoint_path}` as i
  on i.workspace_url = '{t_api.api_client.url}'
  and i.path = e.path
  where e.workspace_url = '{s_api.api_client.url}'
""").collect()

print("to import:")
for r in to_import_records:
  print(f"- {r.path}")

#get joblib tasks
to_import_tasks = [
  delayed(import_content)(
    api=t_api
    ,path=r.path
    ,content=r.content
    ,file_type=r.file_type
    ,dry_run=False
  )
  for r in to_import_records
]

#execute all
Parallel(n_jobs=8, backend="threading", verbose=100)(to_import_tasks)

# COMMAND ----------


