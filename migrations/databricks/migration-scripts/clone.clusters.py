# Databricks notebook source
# MAGIC %run ./cli-lib

# COMMAND ----------

# DBTITLE 1,Login to src and dst
#source: prod, using current add user
s_api = DatabricksAPI.from_azure_interactive_login("05d75c05-fa1a-42e7-9cf1-eb416c396f2d", "https://adb-2636379187030124.4.azuredatabricks.net")

#taget: this env, using current notebook user
t_api = DatabricksAPI.from_notebook_context()

# COMMAND ----------

# DBTITLE 1,download src cluster & libs info
src_clusters = s_api.cluster_service.list_clusters().get('clusters', [])
src_clusters_by_id = { x['cluster_id']: x for x in src_clusters }

src_libs_by_id = {
  x['cluster_id']:  s_api.libraries_service.get_cluster_libraries(x['cluster_id'])
  for x in src_clusters
}

display([ 
  (x['cluster_name'], x['cluster_id'], x['cluster_source'], len(src_libs_by_id[x['cluster_id']])) 
  for x in src_clusters 
])

# COMMAND ----------

self = s_api.dbfs_service

def walk(path, recurisve=True):
  print('parsing:', path)
  for e in self.list(path)['files']:
    if e['is_dir']: 
      yield from walk(e['path'])
    else:
      path = e['path']
      if not path.startswith('dbfs:'):
        path = 'dbfs:' + path
      yield path

folders_to_copy = [ 'dbfs:/im/', 'dbfs:/databricks/scripts' ]

for folder in folders_to_copy:
  for path in walk(folder):
    print(path)
    s_api.dbfs_service.local_write(path, path)

# COMMAND ----------

# DBTITLE 1,Clone logic - creates the cluster
def get_cluster_clone_config(old_config, keys_to_clone=None):
  keys_to_clone = keys_to_clone or {
    'num_workers', 'autoscale', 'cluster_name', 'spark_version', 'spark_conf', 'aws_attributes',
    'node_type_id', 'driver_node_type_id', 'ssh_public_keys', 'custom_tags', 'cluster_log_conf',
    'docker_image', 'spark_env_vars', 'autotermination_minutes', 'enable_elastic_disk', 'instance_pool_id',
    'policy_id', 'pinned_by_user_name', 'data_security_mode', 'init_scripts', 'spark_env_vars'
  }

  new_cfg = {
      k: old_config[k]
      for k in keys_to_clone
      if k in old_config
  }

  #manually remove log dir option
  if 'spark_conf' in new_cfg:
    new_cfg['spark_conf'].pop('spark.eventLog.dir', None)

  #if "6.4" in new_cfg['spark_version']:
  #  new_cfg['spark_version'] = "spark_version": "11.3.x-scala2.12",

  return new_cfg

def clone_single_cluster(src_cluster_id, src_cluster_cfg):
  print("#####################################################")
  #setup new cluster config
  target_cluster_cfg = get_cluster_clone_config(src_cluster_cfg)
  
  #get libs
  src_libs = src_libs_by_id[src_cluster_id]

  #copy dbfs files from cluster and libs source config
  for path in s_api.dbfs_service.get_dbfs_references([target_cluster_cfg, src_libs]):
    if not s_api.dbfs_service.local_exists(path):
      #dont copy files from mount points
      if not path.startswith('dbfs:/mnt/'):
        print("  copying:", path)
        s_api.dbfs_service.local_write(path, path)

  #only create non JOB clusters
  if src_cluster_cfg['cluster_source'] == 'JOB':
    return

  print("  src_cluster_id:", src_cluster_id)
  print("  src_libs:", src_libs)
  
  #create or update cluster config
  print("  target_cluster cfg:", target_cluster_cfg)
  target_cluster_id = t_api.cluster_service.create_or_edit_cluster(target_cluster_cfg)['cluster_id']
  print(". target_cluster_id:", target_cluster_id)
  target_libs = t_api.libraries_service.get_cluster_libraries(target_cluster_id)
  
  #install / reinstall libraries
  print("  target_libs:", target_libs)
  lib_diff = t_api.libraries_service.get_libraries_diff(src_libs, target_libs)
  print('  to install:', lib_diff['to_install'])
  print('  to uninstall:', lib_diff['to_uninstall'])
  
  if lib_diff['to_install']: 
    t_api.libraries_service.install_libraries(target_cluster_id, lib_diff['to_install'])
  if lib_diff['to_uninstall']:
    t_api.libraries_service.uninstall_libraries(target_cluster_id, lib_diff['to_uninstall'])

#execute cloning loop
for src_cluster_id, src_cluster_cfg in src_clusters_by_id.items():
  clone_single_cluster(src_cluster_id, src_cluster_cfg)

# COMMAND ----------

# DBTITLE 1,test single cluster
#clone_single_cluster('0909-051150-fss8sazh', src_clusters_by_id['0909-051150-fss8sazh'])

# COMMAND ----------

# DBTITLE 1,display map of changes
target_clusters = t_api.cluster_service.list_clusters().get('clusters', [])
target_clusters_by_name = { x['cluster_name']: x for x in target_clusters }
target_clusters_by_name

cluster_conversion_map = []

for src_cluster_id, src_cluster_cfg in src_clusters_by_id.items():
  if src_cluster_cfg['cluster_source'] == 'JOB':
    continue
    
  cluster_name = src_cluster_cfg['cluster_name']
  target_cluster_cfg = target_clusters_by_name[cluster_name]
  
  cluster_conversion_map.append({
    'cluster_name': cluster_name
    ,'src_url': s_api.api_client.url
    ,'src_cluster_id': src_cluster_id
    ,'target_cluster_id': target_cluster_cfg['cluster_id']
    ,'target_url': t_api.api_client.url
  })
  
display(cluster_conversion_map)
