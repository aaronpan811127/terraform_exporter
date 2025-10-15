# Databricks notebook source
def search_delta_tables_for_path(path, stop_check=None):
  def default_stop_check(path):
    if "=" in path:
      return True
    
    return False

  stop_check = stop_check or default_stop_check

  if stop_check(path):
    return

  if path.endswith("/_delta_log/"):
    yield path[:-12]

  res = dbutils.fs.ls(path)
  for r in res:
    if r.path[-1] == '/':
      yield from search_delta_tables_for_path(r.path)

# COMMAND ----------

list(search_delta_tables_for_path('/mnt/databricks-automation-exports'))
