# Databricks notebook source
import json
import os

class PathRegistry:
  @classmethod
  def _register_migration_stg_path(cls, key_name, subpath, org_id=None, mount_root="/mnt/databricks-automation-exports"):
    if not subpath:
      raise ValueError("empty subpath")

    if not mount_root:
      raise ValueError("empty mount root")
      
    if os.path.isabs(subpath):
      raise ValueError('subpath cannot be absolute')
      
    if not os.path.isabs(mount_root):
      raise ValueError('mount_root cannot be relative')

    if not org_id:
      ctx = json.loads(dbutils.notebook.entry_point.getDbutils().notebook().getContext().toJson())
      org_id = ctx['tags']['orgId']
      
    p = os.path.abspath(f"{mount_root}/{org_id}/{subpath}")
    
    assert p.startswith(f'{mount_root}/') == True
    
    key = f"PathRegistry.{key_name}"
    spark.conf.set(key, p)
    
    setattr(cls, key_name, p)    
    return p
  
  @classmethod
  def _print(cls):
    print("Path Registry entires (valid in python and SQL):")
    for n in dir(cls):
      if n[0] != '_':
        print(f"- PathRegistry.{n}: {cls.__dict__[n]}")

PathRegistry._register_migration_stg_path('metastore_export_bronze_path', 'metastore-export/bronze')
PathRegistry._register_migration_stg_path('metastore_export_silver_path', 'metastore-export/silver')
PathRegistry._register_migration_stg_path('delta_info_export_bronze_path', 'delta-info/bronze')
PathRegistry._register_migration_stg_path('file_info_export_bronze_path', 'file-info/bronze')
PathRegistry._register_migration_stg_path('dbfs_delta_clone_data_path', 'dbfs_clone/delta_clone.data')
PathRegistry._register_migration_stg_path('dbfs_delta_clone_summary_path', 'dbfs_clone/delta_clone.summary')
PathRegistry._register_migration_stg_path('dbfs_files_clone_data_path', 'dbfs_clone/files_clone.data')
PathRegistry._register_migration_stg_path('dbfs_files_clone_summary_path', 'dbfs_clone/files_clone.summary')
PathRegistry._register_migration_stg_path('workspace_clone_export_checkpoint_path', 'workspace_clone/export.checkpoint')
PathRegistry._register_migration_stg_path('workspace_clone_import_checkpoint_path', 'workspace_clone/import.checkpoint')
PathRegistry._print()

# COMMAND ----------


