# Databricks notebook source
# MAGIC %run ./mount-lib

# COMMAND ----------

# DBTITLE 1,Load mapping from excel
import requests
import pandas as pd

#handle files
pdf = pd.read_excel('/dbfs/FileStore/Maestro_prod_gen1_mounts_29_11_2022__7_.xlsx', sheet_name='secret_addition')

pdf = pdf.where(pd.notnull(pdf), None)
records = pdf.to_dict('records')

mount_master = AzureBatchMountHelper.get_mount_master_from_records(
  records
  ,mount_point_column = 'mountPoint'
  ,source_column = 'gen2_source'
  ,secret_scope_column = 'secret scope'
  ,client_id_column = 'client_id name'
  ,client_secret_column = 'client_secret name'
  ,dry_run_prefix='dry-run'
)

tenant_id = '05d75c05-fa1a-42e7-9cf1-eb416c396f2d'

display(mount_master)

# COMMAND ----------

mount_master

# COMMAND ----------

display(dbutils.fs.mounts())

# COMMAND ----------

#[ ] add duplication source detection
#[+] MISSING CREDS: not skipped, should be ERROR
#[ ] MASS unmount mount point pattern: AzureBatchMountHelper.batch_unmount('/mnt/gen1-dry-run/*')

# COMMAND ----------

# DBTITLE 1,Validate correctness of mappings and display current mount status
mount_validation = AzureBatchMountHelper.validate_mount_master(mount_master, tenant_id=tenant_id)
display(mount_validation)

# COMMAND ----------

mount_validation

# COMMAND ----------

# DBTITLE 1,Mount concurrently all mounts points and return validation results 
mount_validation2 = AzureBatchMountHelper.mount_master_executor(mount_master, tenant_id=tenant_id)

display(mount_validation2)

# COMMAND ----------


