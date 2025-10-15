# Databricks notebook source
# MAGIC %run ../common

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

import os

#safe check to make sure git repos are enabled
assert os.getcwd().startswith('/Workspace/Repos/'), "you must configure workspace repos to be used, and run on 11.x clusster (see https://docs.databricks.com/files/workspace.html#configure-support-for-workspace-files for details)"

os.getcwd()

# COMMAND ----------

# DBTITLE 1,Create DDL Scripts
ddl_scripts = {}

for r in spark.read.load(PathRegistry.metastore_export_silver_path).orderBy(['db_name', 'table_name']).collect():
  fqn = f"ddl_scripts/{r.db_name}__{'views.sql' if r.object_type == 'views' else 'tables.sql'}"
  ddl_scripts[fqn] = ddl_scripts.get(fqn) or []
  script = r.effective_createtab_stmt
  
  if not script:
    script = f"-- DDL CREATION ERROR for {r.db_name}.{r.table_name}\n"
  else:
    script = f"DROP TABLE IF EXISTS {r.db_name}.{r.table_name};\n\n{script}"
    
  ddl_scripts[fqn].append(script)
  
ddl_scripts = {
  k: "-- Databricks notebook source\n"+ ("\n-- COMMAND ----------\n\n".join(v))
  for k, v in ddl_scripts.items()
}

# COMMAND ----------

# DBTITLE 1,Write to disk, therefore to git
for fqn, script in ddl_scripts.items():
  os.makedirs(os.path.dirname(fqn), exist_ok=True)

  with open(fqn, "w") as f:
    f.write(script)
