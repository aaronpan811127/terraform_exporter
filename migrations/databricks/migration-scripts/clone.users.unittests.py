# Databricks notebook source
# MAGIC %run ./cli-lib

# COMMAND ----------

t_api = DatabricksAPI.from_notebook_context()
#tenant_id = '05d75c05-fa1a-42e7-9cf1-eb416c396f2d'
#t_api = DatabricksAPI.from_azure_interactive_login(tenant_id)

users = t_api.scim_service.get_users()
users

# COMMAND ----------

t_api.scim_service.get_users(active_only=True)

# COMMAND ----------

me = t_api.scim_service.whoami()
me

# COMMAND ----------

t_api.scim_service.get_user_by_name(me['userName'])

# COMMAND ----------

me = t_api.scim_service.get_user(me['id'])
me

# COMMAND ----------

t_api.scim_service.get_user_by_ref('grzegorz.rusin@databricks.com')

# COMMAND ----------

t_api.scim_service.get_user_by_ref('Users/grzegorz.rusin@databricks.com')

# COMMAND ----------

t_api.scim_service.get_user_by_ref('Users/500616982842438')

# COMMAND ----------

t_api.scim_service.get_user_by_ref('grzegorz.rusin@databricks.com')

# COMMAND ----------

t_api.scim_service.create_or_update_user('test3@maersk.com', groups=[ 'admins', 'Groups/abc' ], entitlements=["allow-cluster-create"])

# COMMAND ----------

t_api.scim_service.get_group_by_name('xyz')

# COMMAND ----------

t_api.scim_service.get_user_by_name('test@maersk.com')

# COMMAND ----------

t_api.scim_service.update_user('test@maersk.com', groups=['users', 'admins'], entitlements=["allow-cluster-create"])

# COMMAND ----------

t_api.scim_service.get_user_by_name('test@maersk.com')

# COMMAND ----------

t_api.scim_service.list_groups()

# COMMAND ----------

t_api.scim_service.get_group_by_name('abc')

# COMMAND ----------

t_api.scim_service.get_group_by_name('admins')

# COMMAND ----------

if not t_api.scim_service.get_group_by_name('abc'):
  t_api.scim_service.create_group('abc')

# COMMAND ----------

t_api.scim_service._get_value_dict( ['Users/7909204873942582', 'grzegorz.rusin@databricks.com'], ['Users', 'Groups'])

# COMMAND ----------

t_api.scim_service.add_members_to_group('abc', ['Users/7909204873942582', 'grzegorz.rusin@databricks.com'])

# COMMAND ----------

t_api.scim_service.remove_members_from_group('abc', ['Users/7909204873942582', 'grzegorz.rusin@databricks.com'])

# COMMAND ----------

t_api.scim_service.get_group(105271462241602)

# COMMAND ----------

t_api.scim_service.list_groups()

# COMMAND ----------

if not t_api.scim_service.get_group_by_name('abc-copy'):
  t_api.scim_service.create_group('abc-copy')

# COMMAND ----------

g = t_api.scim_service.get_group_by_name('abc')
g

# COMMAND ----------

[ 
  x['$ref']
  for x in g['members']
]

# COMMAND ----------

 t_api.scim_service.get_group_by_name('abc-copy')

# COMMAND ----------

t_api.scim_service.add_members_to_group('abc-copy', ['Users/312789091874113', 'Groups/922478969993764'])

# COMMAND ----------

1/0

# COMMAND ----------

#source security
#TODO: dapi tokens and source urls should be held in KV...
s_api = DatabricksAPI.from_token("https://westeurope.azuredatabricks.net/?o=3183148246676839#", "xxx")

# COMMAND ----------

s_users = s_api.scim_service.get_users()
s_users

# COMMAND ----------

t_api.scim_service.client.perform_query('')

# COMMAND ----------

t_api.scim_service.client.perform_query('')

# COMMAND ----------

group_service.get_groups()

# COMMAND ----------

group_service.get_group_members('admins')

# COMMAND ----------

users = s_api.api_client.perform_query('get', '/preview/scim/v2/Users').get('Resources')
users

# COMMAND ----------

users[0]

# COMMAND ----------

users[0]['userName']

# COMMAND ----------

dir(t_api.group_service)

# COMMAND ----------


