# Databricks notebook source
# MAGIC %run ./mount-lib

# COMMAND ----------

# MAGIC %md ## Mount params

# COMMAND ----------

xxx_client_id = dbutils.secrets.get('gcss_secret', 'data-client-id')
xxx_client_secret = dbutils.secrets.get('gcss_secret', 'data-client-secret')
xxx_tenant_id = '05d75c05-fa1a-42e7-9cf1-eb416c396f2d'
xxx_mount_point = '/mnt/self-tests/abc'
xxx_gen1_source_uri = 'adl://dlsazewsmlitdatalake001.azuredatalakestore.net/datalake-dev/raw/gcss'
xxx_gen2_source_uri = 'abfss://gcss@dlsazewddatalakeraw.dfs.core.windows.net/'

# COMMAND ----------

AzureMountHelper.get_mounts_dict()

# COMMAND ----------

assert len(AzureMountHelper.get_mounts_dict()) > 0

# COMMAND ----------

assert AzureMountHelper.split_uri_to_parts('adl://some.azuredatalakestore.net/datalake-dev/raw/gcss') == ('adl', 'some.azuredatalakestore.net', 'datalake-dev/raw/gcss')
assert AzureMountHelper.split_uri_to_parts('adl://some.azuredatalakestore.net') == ('adl', 'some.azuredatalakestore.net', '')

# COMMAND ----------

assert AzureMountHelper.split_uri_to_parts('abfss://test_container@mygen2.dfs.core.windows.net/test2/bla/xyz') == ('abfss', 'test_container', 'mygen2.dfs.core.windows.net', 'test2/bla/xyz')
assert AzureMountHelper.split_uri_to_parts('abfsx://test_container@mygen2.dfs.core.windows.net/') == ('abfsx', 'test_container', 'mygen2.dfs.core.windows.net', '')

# COMMAND ----------

# MAGIC %md ## Real gen2 mount tests

# COMMAND ----------

# DBTITLE 1,Unmount it first
AzureMountHelper.unmount(xxx_mount_point)
assert AzureMountHelper.check_mount_read_only(xxx_mount_point) == False
AzureMountHelper.get_mounts_dict().get(xxx_mount_point)

# COMMAND ----------

# DBTITLE 1,Mount it back again
#1st time should take a while
AzureMountHelper.mount_gen2(xxx_client_id, xxx_client_secret, xxx_tenant_id, xxx_mount_point, xxx_gen2_source_uri)

# COMMAND ----------

#2nd time it should be fast
AzureMountHelper.mount_gen2(xxx_client_id, xxx_client_secret, xxx_tenant_id, xxx_mount_point, xxx_gen2_source_uri, rw_validate=True)

# COMMAND ----------

assert AzureMountHelper.get_mounts_dict().get(xxx_mount_point) == {'source': 'abfss://gcss@dlsazewddatalakeraw.dfs.core.windows.net/',
 'encryptionType': ''}

# COMMAND ----------

assert AzureMountHelper.check_mount_read_only(xxx_mount_point) == True

# COMMAND ----------

assert AzureMountHelper.check_mount_read_write(xxx_mount_point) == True

# COMMAND ----------

#should be mounted
assert AzureMountHelper.is_gen2_already_mounted(xxx_mount_point, xxx_gen2_source_uri, False) == True
assert AzureMountHelper.is_gen2_already_mounted(xxx_mount_point, xxx_gen2_source_uri, True) == True

#this should not be mounted
assert AzureMountHelper.is_gen2_already_mounted(xxx_mount_point, xxx_gen2_source_uri+'x', False) == False
assert AzureMountHelper.is_gen2_already_mounted(xxx_mount_point, xxx_gen2_source_uri+'x', True) == False

#gen1 should not be mounted either
assert AzureMountHelper.is_gen1_already_mounted(xxx_mount_point, xxx_gen1_source_uri, False) == False
assert AzureMountHelper.is_gen1_already_mounted(xxx_mount_point, xxx_gen1_source_uri, True) == False

# COMMAND ----------

# MAGIC %md ## Real gen1 mount tests

# COMMAND ----------

xxx_mount_point, AzureMountHelper.get_mounts_dict().get(xxx_mount_point)

# COMMAND ----------

#1st time should take a while
AzureMountHelper.mount_gen1(xxx_client_id, xxx_client_secret, xxx_tenant_id, xxx_mount_point, xxx_gen1_source_uri)

# COMMAND ----------

#2nd time should be fast
AzureMountHelper.mount_gen1(xxx_client_id, xxx_client_secret, xxx_tenant_id, xxx_mount_point, xxx_gen1_source_uri)

# COMMAND ----------

assert AzureMountHelper.get_mounts_dict().get(xxx_mount_point) == {'source': 'adl://dlsazewsmlitdatalake001.azuredatalakestore.net/datalake-dev/raw/gcss',
 'encryptionType': ''}
assert AzureMountHelper.check_mount_read_only(xxx_mount_point) == True
assert AzureMountHelper.check_mount_read_write(xxx_mount_point) == True
assert AzureMountHelper.is_gen1_already_mounted(xxx_mount_point, xxx_gen1_source_uri, False) == True
assert AzureMountHelper.is_gen1_already_mounted(xxx_mount_point, xxx_gen1_source_uri, True) == True

assert AzureMountHelper.is_gen1_already_mounted(xxx_mount_point, xxx_gen1_source_uri+'x', False) == False
assert AzureMountHelper.is_gen1_already_mounted(xxx_mount_point, xxx_gen1_source_uri+'x', True) == False

assert AzureMountHelper.is_gen2_already_mounted(xxx_mount_point, xxx_gen2_source_uri, False) == False
assert AzureMountHelper.is_gen2_already_mounted(xxx_mount_point, xxx_gen2_source_uri, True) == False

# COMMAND ----------


