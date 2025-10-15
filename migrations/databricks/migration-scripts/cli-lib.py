# Databricks notebook source
# MAGIC %sh apt-get install -y azure-cli

# COMMAND ----------

# MAGIC %pip install databricks-cli==0.17.3

# COMMAND ----------

import subprocess
import sys
import json
import base64
import os
import requests
import uuid
from copy import deepcopy
from requests.exceptions import HTTPError

from databricks_cli.sdk import ApiClient
from databricks_cli.jobs.api import JobsService
from databricks_cli.runs.api import RunsApi
from databricks_cli.clusters.api import ClusterService
from databricks_cli.pipelines.api import PipelinesApi
from databricks_cli.secrets.api import SecretService
from databricks_cli.workspace.api import WorkspaceService
from databricks_cli.libraries.api import LibrariesApi
from databricks_cli.groups.api import GroupsService
from databricks_cli.dbfs.api import DbfsService

# COMMAND ----------

class BetterWorkspaceService(WorkspaceService):
  def __init__(self, client):
    super().__init__(client)
      
  def list_split(self, path):
    dirs = []
    other = []

    for r in self.list(path).get('objects', []):
      if r['object_type'] == 'DIRECTORY':
        dirs.append(r)
      else:
        other.append(r)

    return dirs,other

  def exists(self, path):
    try:
      return self.get_status(path)
    except HTTPError as e:
      if e.response.status_code != 404:
        raise

    return None

# COMMAND ----------

class BetterLibrariesService(LibrariesApi):
  def __init__(self, client):
    super().__init__(client)

  def get_cluster_libraries(self, cluster_id):
    return [ 
      x['library'] 
      for x in self.cluster_status(cluster_id).get('library_statuses', []) 
    ]
    
  @classmethod
  def get_libraries_diff(cls, src_libs, target_libs):
    x_src_libs = [json.dumps(x) for x in src_libs]
    x_target_libs = [json.dumps(x) for x in target_libs]

    to_install = [json.loads(x) for x in (set(x_src_libs) - set(x_target_libs))]
    to_remove = [json.loads(x) for x in (set(x_target_libs) - set(x_src_libs))]

    return { 'to_install': to_install, 'to_uninstall': to_remove} 

# COMMAND ----------

class BetterSecretService(SecretService):
  def __init__(self, client):
    super().__init__(client)

  def get_secret_scope(self, name:str):
    for s in self.list_scopes().get('scopes', []):
      if s['name'] == name:
        return s

    return None

  def create_secret_scope_from_dict(self, scope_name, scope_definition:dict):
    if scope_definition['backend_type'] == 'AZURE_KEYVAULT':
      self.create_scope(
        scope_name
        ,backend_azure_keyvault=scope_definition['keyvault_metadata']
        ,scope_backend_type='AZURE_KEYVAULT'
        ,initial_manage_principal=scope_definition.get('initial_manage_principal', 'users')
      )
    else:
      raise ValueError('not implemented exception')

  def create_or_update_scope(self, scope_name:str, scope_definition:dict, dry_run=False):
    t = self.get_secret_scope(scope_name)
    if not t:
      print(f'{scope_name}: does not exist, creating')
      if dry_run:
        return
      self.create_secret_scope_from_dict(scope_name, scope_definition)
    elif t != scope_definition:
      print(f'{scope_name}: scope exists, but has different definition, recreating')
      if dry_run:
        return

      self.delete_scope(scope_name)
      self.create_secret_scope_from_dict(scope_name, scope_definition)
    else:
      print(f'{scope_name}: scope exist and already has correct defintion')

  def batch_clone_secret_scopes(self, list_of_scope_def, dry_run=False):
    for scope_def in list_of_scope_def:
      scope_name = scope_def['name']

      self.create_or_update_scope(scope_name, scope_def, dry_run=dry_run)


# COMMAND ----------

class BetterSCIMService:
  def __init__(self, client):
    self.client = client

  def get_users(self, active_only=None):
    query = ""

    if active_only is not None:
      if active_only:
        query = "?filter=active+eq+true"
      else:
        query = "?filter=active+eq+false"

    return self.client.perform_query('get', f'/preview/scim/v2/Users{query}').get('Resources')

  def get_user_by_ref(self, ref):
    if not ref:
      return None

    if isinstance(ref, dict):
      return self.get_user_by_ref(ref.get('$ref') or ref.get('value'))
    
    ref = str(ref)
    if ref.startswith('Users/'):
      return self.get_user_by_ref(ref.split('/', 1)[1])
    
    if "@" in ref:
      return self.get_user_by_name(ref)
    
    return self.get_user(ref)

  def get_user_by_name(self, user_name):
    ret = self.client.perform_query('get', f'/preview/scim/v2/Users?filter=userName+eq+{user_name}').get('Resources')
    return ret[0] if ret else None

  def get_user(self, user_id):
    try:
      return self.client.perform_query('get', f'/preview/scim/v2/Users/{user_id}')
    except requests.exceptions.HTTPError as e:
      if e.response.status_code == 404:
        return None
      raise

  def _get_value_dict(self, values, resolve_value_as=None):
    values = values or []
    ret = []
    resolve_value_as = resolve_value_as or []

    for v in values:
      if isinstance(v, dict):
        vid = v.get('$ref') or ref.get('value')
      else:
        vid = str(v)

      key = None

      if vid.startswith('Users/'):
        key = (self.get_user_by_ref(vid) or {}).get('id')
      elif vid.startswith('Groups/'):
        key = (self.get_group_by_ref(vid) or {}).get('id')
      elif vid.startswith('ServicePrincipals/'):
        key = (self.get_service_principal_by_ref(vid) or {}).get('id') 
      elif not resolve_value_as:
        key = vid
      else:
        if "Groups" in resolve_value_as:
          key = (self.get_group_by_ref(vid) or {}).get('id')
        
        if "Users"  in resolve_value_as:
          key = (self.get_user_by_ref(vid) or {}).get('id')

      if not key:
        raise ValueError(f"could not resolve: {v}")

      ret.append( {"value": key })

    return ret

  def create_user(self, user_name, groups=None, entitlements=None):
    d = {
      'userName': user_name
      ,'groups': self._get_value_dict(groups, ['Groups'])
      ,'entitlements': self._get_value_dict(entitlements)
      ,"schemas": [ "urn:ietf:params:scim:schemas:core:2.0:User" ]
    }

    return self.client.perform_query('post', '/preview/scim/v2/Users', d)

  def update_user(self, user_name, groups=None, entitlements=None, create_if_does_not_exist=False):
    d = {
      'userName': user_name
      ,'groups': self._get_value_dict(groups, ['Groups'])
      ,'entitlements': self._get_value_dict(entitlements)
      ,"schemas": [ "urn:ietf:params:scim:schemas:core:2.0:User" ]
    }

    user_def = self.get_user_by_name(user_name)
    if not user_def:
      if create_if_does_not_exist:
        return self.create_user(user_name, groups=groups, entitlements=entitlements)

      raise ValueError(f"user does not exist: {user_name}")

    return self.client.perform_query('put', f'/preview/scim/v2/Users/{user_def["id"]}', d)

  def create_or_update_user(self, user_name, groups=None, entitlements=None):
    return self.update_user(user_name, groups=groups, entitlements=entitlements, create_if_does_not_exist=True)

  def delete_user(self, user_id):
    return self.client.perform_query('delete', f'/preview/scim/v2/Users/{user_id}')

  def whoami(self):
    return self.client.perform_query('get', f'/preview/scim/v2/Me')

  def get_groups(self):
    return self.client.perform_query('get', f'/preview/scim/v2/Groups').get('Resources')

  def get_group_by_name(self, group_name):
    ret = self.client.perform_query('get', f'/preview/scim/v2/Groups?filter=displayName+eq+{group_name}').get('Resources')
    return ret[0] if ret else None

  def get_group(self, group_id):
    try:
      return self.client.perform_query('get', f'/preview/scim/v2/Groups/{group_id}')
    except requests.exceptions.HTTPError as e:
      if e.response.status_code == 404:
        return None
      raise

  def create_group(self, group_name, members=None, entitlements=None):
    d = {
      "schemas": [ "urn:ietf:params:scim:schemas:core:2.0:Group" ]
      ,"displayName": group_name
      ,"members": self._get_value_dict(members, ['Groups', 'Users'])
      ,"entitlements": self._get_value_dict(entitlements)
    }

    return self.client.perform_query('post', '/preview/scim/v2/Groups', d)

  def get_group_by_ref(self, ref):
    if not ref:
      return None

    if isinstance(ref, dict):
      return self.get_group_by_ref(ref.get('$ref') or ref.get('value'))
    
    ref = str(ref)
    if ref.startswith('Groups/'):
      return self.get_group_by_ref(ref.split('/', 1)[1])
    
    if ref.isnumeric():
      return self.get_group(ref)
    
    return self.get_group_by_name(ref)

  def add_members_to_group(self, group_name, members):
    if not isinstance(members, list):
      members = [ members ]

    group_id = (self.get_group_by_ref(group_name) or {}).get('id')
    if not group_id:
      raise ValueError(f'unknown group: {group_name}')

    ids = self._get_value_dict(members, ['Groups', 'Users'])

    return self.client.perform_query(
      'patch'
      ,f'/preview/scim/v2/Groups/{group_id}' 
      ,{
        "schemas": [ "urn:ietf:params:scim:api:messages:2.0:PatchOp" ],
        "Operations": [
          {
            "op":"add",
            "value": {
              "members": ids
            }
          }
        ]
      })

  def remove_members_from_group(self, group_name, members):
    if not isinstance(members, list):
      members = [ members ]

    group_id = (self.get_group_by_ref(group_name) or {}).get('id')
    if not group_id:
      raise ValueError(f'unknown group: {group_name}')

    op_paths = [ 
      {
        "op": "remove"
        ,"path": f'members[value eq \"{x["value"]}\"]'
      }
      for x in self._get_value_dict(members, ['Groups', 'Users'])
    ]

    return self.client.perform_query(
      'patch'
      ,f'/preview/scim/v2/Groups/{group_id}' 
      ,{
        "schemas": [ "urn:ietf:params:scim:api:messages:2.0:PatchOp" ],
        "Operations": op_paths
      })

  def get_service_principals(self):
    return self.client.perform_query('get', '/preview/scim/v2/ServicePrincipals').get('Resources')

  def get_service_principal_by_ref(self, ref):
    if not ref:
      return None

    if isinstance(ref, dict):
      return self.get_service_principal_by_ref(ref.get('$ref') or ref.get('value'))
    
    ref = str(ref)
    if ref.startswith('ServicePrincipals/'):
      return self.get_service_principal_by_ref(ref.split('/', 1)[1])
    
    if "-" in ref:
      return self.get_service_principal_by_application_id(ref)
    
    return self.get_service_principal(ref)

  def get_service_principal_by_application_id(self, application_id):
    ret = self.client.perform_query('get', f'/preview/scim/v2/ServicePrincipals?filter=applicationId+eq+{application_id}').get('Resources')
    return ret[0] if ret else None

  def get_service_principal(self, service_principal_id):
    try:
      return self.client.perform_query('get', f'/preview/scim/v2/ServicePrincipals/{service_principal_id}')
    except requests.exceptions.HTTPError as e:
      if e.response.status_code == 404:
        return None
      raise

  def create_service_principal(self, application_id, display_name, groups=None, entitlements=None):
    d = {
      'displayName': display_name
      ,'applicationID': application_id
      ,'groups': self._get_value_dict(groups, ['Groups'])
      ,'entitlements': self._get_value_dict(entitlements)
      ,"schemas": [ "urn:ietf:params:scim:schemas:core:2.0:ServicePrincipal" ]
    }

    return self.client.perform_query('post', '/preview/scim/v2/ServicePrincipals', d)

  def delete_service_principal(self, service_principal_id):
    return self.client.perform_query('delete', f'/preview/scim/v2/ServicePrincipals/{service_principal_id}')

  def get_service_principal_by_ref(self, ref):
    if not ref:
      return None

    if isinstance(ref, dict):
      return self.get_service_principal_by_ref(ref.get('$ref') or ref.get('value'))
    
    ref = str(ref)
    if ref.startswith('ServicePrincipals/'):
      return self.get_service_principal_by_ref(ref.split('/', 1)[1])
    
    if ref.isnumeric():
      return self.get_service_principal(ref)
    
    return self.get_service_principal_by_application_id(ref)

  @classmethod
  def get_users_cross_workspace_mapping(cls, s_scim_service, t_scim_service):
    s_users = s_scim_service.get_users()
    t_users = t_scim_service.get_users()
    t_users_by_user_name = { x['userName']: x for x in t_users }

    xref = {}

    for x in s_users:
      xref['Users/' + x['id']] = 'Users/' + t_users_by_user_name[x['userName']]['id']

    return xref

  @classmethod
  def get_groups_cross_workspace_mapping(cls, s_scim_service, t_scim_service):
    s_groups = s_scim_service.get_groups()
    t_groups = t_scim_service.get_groups()
    t_groups_by_display_name = { x['displayName']: x for x in t_groups }

    xref = {}

    for x in s_groups:
      xref['Groups/' + x['id']] = 'Groups/' + t_groups_by_display_name[x['displayName']]['id']

    return xref

  @classmethod
  def get_service_principals_cross_workspace_mapping(cls, s_scim_service, t_scim_service):
    s_service_principals = s_api.scim_service.get_service_principals()
    t_service_principals = t_api.scim_service.get_service_principals()
    t_service_principals_by_application_id = { x['applicationId']: x for x in t_service_principals }

    xref = {}

    for x in s_service_principals:
      xref['ServicePrincipals/' + x['id']] = 'ServicePrincipals/' + t_service_principals_by_application_id[x['applicationId']]['id']

    return xref

  @classmethod
  def get_group_membership_cross_workspace_mapping(cls, s_scim_service, t_scim_service):
    users_xref = cls.get_users_cross_workspace_mapping(s_scim_service, t_scim_service)
    groups_xref = cls.get_groups_cross_workspace_mapping(s_scim_service, t_scim_service)
    service_principals_xref = cls.get_service_principals_cross_workspace_mapping(s_scim_service, t_scim_service)

    return { **users_xref, **groups_xref, **service_principals_xref }


# COMMAND ----------

class BetterClusterService(ClusterService):
  def __init__(self, client):
    super().__init__(client)

  def get_cluster_by_name(self, cluster_name):
    for c in self.list_clusters().get('clusters', []):
      if c['cluster_name'] == cluster_name:
        return c

    return None

  def recreate_cluster(self, new_cluster_cfg):
    cluster_name = new_cluster_cfg['cluster_name']
    existing_cluster_cfg = self.get_cluster_by_name(cluster_name)
    if existing_cluster_cfg:
      self.permanent_delete_cluster(existing_cluster_cfg['cluster_id'])

    return self.client.perform_query('post', '/clusters/create', new_cluster_cfg)
    
  def create_or_edit_cluster(self, new_cluster_cfg):
    new_cluster_cfg = deepcopy(new_cluster_cfg)
    cluster_name = new_cluster_cfg['cluster_name']
    existing_cluster_cfg = self.get_cluster_by_name(cluster_name)
    
    if existing_cluster_cfg:
      new_cluster_cfg['cluster_id'] = existing_cluster_cfg['cluster_id']
      self.client.perform_query('post', '/clusters/edit', new_cluster_cfg)
      return { 'cluster_id' : new_cluster_cfg['cluster_id'] }
    else:
      return self.client.perform_query('post', '/clusters/create', new_cluster_cfg)

# COMMAND ----------

class BetterDbfsService(DbfsService):
  def __init__(self, client):
    super().__init__(client)

  def read_binary_iterator(self, path, offset=0, length=None):
    for d in self.read_b64_iterator(path, offset, length):
      yield base64.b64decode(d)

  def read_b64_iterator(self, path, offset=0, length=None):
    offset = offset or 0

    while True:
      r = self.read(path, offset=offset, length=length)
      if not r['bytes_read']:
        return
      
      offset += r['bytes_read']
      yield r['data']

  @classmethod
  def dbfs_to_local_path(cls, dbfs_path):
    if dbfs_path.startswith('dbfs:/'):
      dbfs_path = dbfs_path.replace('dbfs:/', '/dbfs/')

    return dbfs_path

  def local_write(self, remote_path, local_path, chunk_size=None):
    if not remote_path.startswith('dbfs:/'):
      raise ValueError("remote path must start with dbfs:/")

    local_path = self.dbfs_to_local_path(local_path)
    local_dir = os.path.dirname(local_path)
    os.makedirs(local_dir, exist_ok=True)

    with open(local_path, 'wb') as f:
      bytes_copied = 0
      for chunk in self.read_binary_iterator(remote_path, length=chunk_size):
        bytes_copied += len(chunk)
        f.write(chunk)

    return bytes_copied

  @classmethod
  def local_exists(cls, path):
    path = cls.dbfs_to_local_path(path)

    return os.path.exists(path)

  @classmethod
  def get_dbfs_references(cls, obj, files_only=True):
    if isinstance(obj, str):
      if obj.startswith('dbfs:/'):
        if files_only:
          if obj[-1] != '/':
            yield obj
        else:
          yield obj
    elif isinstance(obj, (list, tuple)):
      for e in obj:
        yield from cls.get_dbfs_references(e, files_only=files_only)
    elif isinstance(obj, dict):
      for key, value in obj.items():
        yield from cls.get_dbfs_references(key, files_only=files_only)
        yield from cls.get_dbfs_references(value, files_only=files_only)

# COMMAND ----------

class DatabricksAPI:
  def __init__(self, host:str, token:str, api_client:ApiClient=None):
    self.api_client = api_client or ApiClient(host=host, token=token)
    self.cluster_service = BetterClusterService(self.api_client)
    self.dbfs_service = BetterDbfsService(self.api_client)
    self.group_service = GroupsService(self.api_client)
    self.jobs_service = JobsService(self.api_client)
    self.libraries_service = BetterLibrariesService(self.api_client)
    self.runs_service = RunsApi(self.api_client)
    self.scim_service = BetterSCIMService(self.api_client)
    self.secret_service = BetterSecretService(self.api_client)
    self.workspace_service = BetterWorkspaceService(self.api_client)
    
  @classmethod
  def _get_notebook_context(cls):
    return json.loads(dbutils.notebook.entry_point.getDbutils().notebook().getContext().toJson())
  
  @classmethod
  def from_notebook_context(cls):
    ctx = cls._get_notebook_context()
    api_host = 'https://' + ctx['tags']['browserHostName']
    api_token = ctx['extraContext']['api_token']
    
    return DatabricksAPI(api_host, api_token)
  
  @classmethod
  def _get_az_aad_token_interactive(cls, tenant_id):
    process = subprocess.Popen(
      ["az", "login", "--tenant", tenant_id], stdout=subprocess.PIPE, stderr=subprocess.STDOUT
    )
    for line in process.stdout:
      print(line.decode('utf-8'), end='')
      
    p = subprocess.run(["az", "account", "get-access-token", "--resource", "2ff814a6-3304-4ab8-85cb-cd0e6f879c1d"], capture_output=True, text=True)
    az_access_token_json = p.stdout
    az_access_token = json.loads(az_access_token_json)
    return az_access_token['accessToken']
  
  @classmethod
  def from_azure_interactive_login(cls, tenant_id, api_host=None):
    az_access_token = cls._get_az_aad_token_interactive(tenant_id)
    ctx = cls._get_notebook_context()
    api_host = api_host or ('https://' + ctx['tags']['browserHostName'])
    
    return DatabricksAPI(api_host, az_access_token)
  
  @classmethod
  def from_token(cls, host, token):
    return DatabricksAPI(host, token)

  @classmethod
  def from_api_client(cls, api_client):
    return DatabricksAPI(api_client=api_client)
