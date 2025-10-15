# Databricks notebook source
# MAGIC %pip install sh==1.14.3

# COMMAND ----------

# DBTITLE 1,Wrappers for joblib tasks
import functools

def result_exception_handler(func):
  @functools.wraps(func)
  def _wrapped(*args, **kwargs):
    exception = None
    
    try:
      ret = func(*args, **kwargs)
    except Exception as e:
      exception = e
      ret = None
      
    return { 'exception': exception, 'result': ret, 'args': args, 'kwargs': kwargs}
  
  return _wrapped

def flattened_dict_result_exception_hanlder(func):
  @functools.wraps(func)
  def _wrapped(*args, **kwargs):
    r = result_exception_handler(func)(*args, **kwargs)
    d = {}
    d.update(**(r['kwargs'] or {}))
    d.update(**(r['result'] or {}))
    d['exception'] = r['exception']
    
    return d
  
  return _wrapped

# COMMAND ----------

# DBTITLE 1,Get path_size functions
import sh
      
@flattened_dict_result_exception_hanlder
def get_path_size(path):
  size_bytes, resolved_path = sh.du('-s', path).rstrip("\r\n").split('\t', 1)
  return {'resolved_path': resolved_path, 'size_bytes': int(size_bytes)}  

def get_path_size_schema():
  return "exception:string,path:string,resolved_path:string,size_bytes:int"

# COMMAND ----------

# DBTITLE 1,rsync
import os

@result_exception_handler
def rsync_folder(src_path, dst_path):
  if src_path[-1] != '/':
    src_path = src_path + "/"
    
  if dst_path[-1] != '/':
    dst_path = dst_path + "/"

  os.makedirs(dst_path, exist_ok=True)

  #print(f"{src_path=}\n{dst_path=}")

  sh.rsync('-rWhv', src_path, dst_path)
