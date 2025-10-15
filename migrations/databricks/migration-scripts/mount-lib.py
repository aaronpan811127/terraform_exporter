# Databricks notebook source
# MAGIC %pip install xlrd openpyxl

# COMMAND ----------

import urllib
import pandas as pd
from copy import deepcopy
from joblib import Parallel, delayed

# COMMAND ----------

class AzureMountHelper:
  debug = False
  
  def __init__(self):
    pass
  
  @classmethod
  def get_mounts_dict(cls):
    return { 
       m.mountPoint : { 'source': m.source, 'encryptionType': m.encryptionType }
        for m in dbutils.fs.mounts()
      }
    
  @classmethod
  def check_mount_read_only(cls, mount_point):
    if not mount_point.startswith('/mnt/'):
      raise ValueError(f"invalid mount point: {mount_point}")
    
    try:
      dbutils.fs.ls(mount_point)
      return True
    except Exception as e:
      return False
  
  @classmethod
  def check_mount_read_write(cls, mount_point):
    if not cls.check_mount_read_only(mount_point):
      return False
    
    test_folder = f"{mount_point}/__dummy_test_mount_folder_poc_unique_name"
                       
    try:
      dbutils.fs.put(test_folder + '/_mount_test.txt', "this is a test", True)
      dbutils.fs.rm(test_folder, True)
      return True
    except Exception as e:
      print(f"read failed: {mount_point}: {e}")
      return False
      
  @classmethod
  def unmount(cls, mount_point):
    if not mount_point.startswith('/mnt/'):
      raise ValueError(f"invalid mount point: {mount_point}")
      
    try:
      dbutils.fs.unmount(mount_point)
      return True
    except Exception as e:
      return False
  
  @classmethod
  def get_source_uri_scheme(cls, uri):
    scheme = cls.split_uri_to_parts(uri)[0] 
  
    if scheme in ['adl', 'abfss']:
      return scheme
    
    raise ValueError(f'invalid scheme: {scheme}')
  
  @classmethod
  def split_uri_to_parts(cls, uri):
    r = urllib.parse.urlparse(uri)
      
    return r.scheme, *r.netloc.split('@', 1), r.path[1:]
  
  @classmethod
  def is_already_mounted(cls, mount_point, source, scheme, rw_validate=False):
    if cls.split_uri_to_parts(source)[0] != scheme:
      raise ValueError('invalid uri scheme')
    
    current_mount = cls.get_mounts_dict().get(mount_point)
    
    if not current_mount:
      return False
    
    if current_mount['source'] != source:
      return False
    
    if rw_validate:
      return cls.check_mount_read_write(mount_point)
    else:
      return cls.check_mount_read_only(mount_point)
  
  
  @classmethod
  def is_gen1_already_mounted(cls, mount_point, source, rw_validate=False):
    return cls.is_already_mounted(mount_point, source, 'adl', rw_validate)
    
  @classmethod
  def is_gen2_already_mounted(cls, mount_point, source, rw_validate=False):
    return cls.is_already_mounted(mount_point, source, 'abfss', rw_validate)
  
  @classmethod
  def mount_gen1(cls, client_id, client_secret, tenant_id, mount_point, source, force=False, rw_validate=False):
    if not force and cls.is_gen1_already_mounted(mount_point, source, rw_validate):
      return True
    
    cls.unmount(mount_point)
    
    configs = {"fs.adl.oauth2.access.token.provider.type": "ClientCredential",
         "fs.adl.oauth2.client.id": client_id,
         "fs.adl.oauth2.credential": client_secret,
         "fs.adl.oauth2.refresh.url": f"https://login.microsoftonline.com/{tenant_id}/oauth2/token"}

    dbutils.fs.mount(
      source = source
      ,mount_point = mount_point
      ,extra_configs = configs
    )

    if not cls.is_gen1_already_mounted(mount_point, source, rw_validate):
      raise ValueError(f'{mount_point} was mounted, but failed validation: {rw_validate=}')

    return True
  
  @classmethod
  def mount_gen2(cls, client_id, client_secret, tenant_id, mount_point, source, force=False, rw_validate=False):    
    if not force and cls.is_gen2_already_mounted(mount_point, source, rw_validate):
      return True
    
    cls.unmount(mount_point)
    
    configs = {"fs.azure.account.auth.type": "OAuth",
        "fs.azure.account.oauth.provider.type": "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
        "fs.azure.account.oauth2.client.id": client_id,
        "fs.azure.account.oauth2.client.secret": client_secret,
        "fs.azure.account.oauth2.client.endpoint": f"https://login.microsoftonline.com/{tenant_id}/oauth2/token"}

    dbutils.fs.mount(
      source = source
      ,mount_point = mount_point
      ,extra_configs = configs
    )

    if not cls.is_gen2_already_mounted(mount_point, source, rw_validate):
      raise ValueError(f'{mount_point} was mounted, but failed validation: {rw_validate=}')
      
    return True

# COMMAND ----------

class AzureBatchMountHelper:

  @classmethod
  def replace_mount_prefix(cls, mount_point, dry_run_prefix):
    if not mount_point:
      return mount_point
    
    if not dry_run_prefix:
      return mount_point
    
    if not mount_point.startswith('/mnt/'):
      raise ValueError(f'invalid mount point: {mount_point}')

    if dry_run_prefix[0] == '/' or dry_run_prefix[-1] == '/':
      raise ValueError(f'dry run prefix must not start of end with /: {dry_run_prefix}')

    return mount_point.replace('/mnt/', f'/mnt/{dry_run_prefix}/', 1)
  
  @classmethod
  def _resolve_value(cls, secret_scope, val):
    if not val:
      return val
    
    if val.startswith('kv://'):
      val = dbutils.secrets.get(secret_scope, val[5:])
      
    return val
  
  @classmethod
  def get_mount_master_from_records(cls, records, mount_point_column, source_column, secret_scope_column, client_id_column, client_secret_column, dry_run_prefix=None):
    res =[]
    
    def _resolve_field(d, secret_scope, target_key, val):
      try:
        d[target_key] = cls._resolve_value(secret_scope, val)
      except Exception as e:
        if not d.get('validation.error'):
          d['validation.error'] = str(e)
        else:
          d['validation.error'] = d['validation.error'] + ", " + str(e)
          
        d[target_key] = None

    for r in records:
      secret_scope = r[secret_scope_column]
    
      d = {}
      _resolve_field(d, secret_scope, 'mount_point', r[mount_point_column])
      _resolve_field(d, secret_scope, 'source', r[source_column])
      _resolve_field(d, secret_scope, 'client_id', r[client_id_column])
      _resolve_field(d, secret_scope, 'client_secret', r[client_secret_column])
          
      d['mount_point'] = cls.replace_mount_prefix(d['mount_point'], dry_run_prefix)
        
      res.append(d)
      
    return res

  @classmethod
  def validate_mount_master(cls, mount_master, tenant_id, skip_empty_sources=True):
    mount_result = []

    for r in mount_master:
      m = deepcopy(r)
    
      mount_point = m['mount_point']
      source = m['source']
      client_id = m['client_id']
      client_secret = m['client_secret']
  
      m['validation.mount_status'] = 'SKIPPED'
      m['validation.mount_status_detail'] = {
        'source_ok': False
        ,'read_ok': False
        ,'write_ok': False
      }
      m['validation.warning'] = ''
      m['validation.error'] = m.get('validation.error', '')
      
      mount_result.append(m)
      
      if m['validation.error']:
        m['validation.mount_status'] = 'INPUT ERROR'
        continue

      try:
        if not mount_point:
          raise ValueError('mount is empty')

        if not source:
          if skip_empty_sources:
            m['validation.warning'] = 'skipped: source is not defined'
            continue

          raise ValueError(f'source is empty')
          
        source_scheme = AzureMountHelper.get_source_uri_scheme(source)
        m['validation.source_scheme'] = source_scheme
          
        if source_scheme == 'adl':
          m['validation.mount_function'] = AzureMountHelper.mount_gen1
        elif source_scheme == 'abfss':
          m['validation.mount_function'] = AzureMountHelper.mount_gen2
        else:
          raise ValueError(f'invalid source type: {source_type}')
                    
        if not client_id:
          raise ValueError(f'client_id is empty')

        if not client_secret:
          raise ValueError(f'client_secret is empty')

        m['validation.mount_args'] = { 
          'client_id': client_id
          ,'client_secret': client_secret
          ,'tenant_id': tenant_id
          ,'mount_point': mount_point
          ,'source': source
        }

        m['validation.mount_status_detail']['source_ok'] = AzureMountHelper.get_mounts_dict().get(mount_point, {}).get('source') == source
        if m['validation.mount_status_detail']['source_ok']:
          m['validation.mount_status_detail']['read_ok'] = AzureMountHelper.check_mount_read_only(mount_point)
          m['validation.mount_status_detail']['write_ok'] = AzureMountHelper.check_mount_read_write(mount_point)

        if m['validation.mount_status_detail']['write_ok']:
          m['validation.mount_status'] = 'WRITE TESTED'
        elif m['validation.mount_status_detail']['read_ok']:
          m['validation.mount_status'] = 'READ TESTED'
        else:
          m['validation.mount_status'] = 'MOUNT ERROR'

      except Exception as e:
        m['validation.error'] = str(e)

    return mount_result

  @classmethod
  def mount_master_executor(cls, mount_master, tenant_id, skip_empty_sources=True, mount_threads=32):  
    def _exception_handler(func):
      def handler(*args, **kwargs):
        try:
          return func(*args, **kwargs)
        except Exception as e:
          return e

      return handler

    #pre validation to get args
    mount_validation_pre = cls.validate_mount_master(mount_master, tenant_id=tenant_id)

    #build tasks to run concurrently
    mount_tasks = [
      delayed(_exception_handler(m['validation.mount_function']))(**m['validation.mount_args'])
      for m in mount_validation_pre
      if 'validation.mount_function' in m
    ]

    #run the parallel mount
    mount_tasks_results = Parallel(n_jobs=mount_threads, backend='threading', verbose=100)(mount_tasks)

    #compute the validation again and add mount exceptions to the message
    mount_validation_post = cls.validate_mount_master(mount_master, tenant_id=tenant_id)

    for idx, r in enumerate(mount_tasks_results):
      v = mount_validation_post[idx]
      if r == True:
        v['mount_executor.result'] = 'OK'
        v['mount_executor.exception'] = ''
      else:
        v['mount_executor.result'] = 'ERROR'
        v['mount_executor.exception'] = str(r)

    return mount_validation_post

# COMMAND ----------

def unredact_pandas_columns(df, columns, unredacted_column_suffix=None):
  def _unredact_column(c):
    return c[0] + '<b></b>' + c[1:]

  if not isinstance(columns, list):
    columns = [ columns ]
  
  for column_name in columns:
    target_column = (column_name + unredacted_column_suffix) if unredacted_column_suffix else column_name
    df[target_column] = df.apply(lambda r: _unredact_column(r[column_name]), axis=1)
    
  return df

def display_unredacted(df, columns, unredacted_column_suffix=None):
  if not isinstance(df, pd.DataFrame):
    df = pd.DataFrame(df)
    
  df = unredact_pandas_columns(df, columns, unredacted_column_suffix)
  html = df.to_html(escape=False)
  displayHTML(html)
