# Databricks notebook source
# MAGIC %run ./cli-lib

# COMMAND ----------

# MAGIC %md ## Auth into source and target workspaces

# COMMAND ----------

#target, this workspace
t_api = DatabricksAPI.from_notebook_context()

#source, prod workspace
tenant_id = '05d75c05-fa1a-42e7-9cf1-eb416c396f2d'

#prd
#s_host = 'https://adb-368994558150296.16.azuredatabricks.net'

#dev
s_host = 'https://adb-3183148246676839.19.azuredatabricks.net'
s_api = DatabricksAPI.from_azure_interactive_login(tenant_id, s_host)

# COMMAND ----------

# MAGIC %md ## Create Users

# COMMAND ----------

# DBTITLE 1,Get source users
s_users = s_api.scim_service.get_users()
s_users

# COMMAND ----------

# DBTITLE 1,Clone users names (w/o security clone)
for u in s_users:
  user_name = u['userName']
  if t_api.scim_service.get_user_by_name(user_name):
    print('already exists:', user_name)
  else:
    print('create:', user_name)
    t_api.scim_service.create_or_update_user(user_name)

# COMMAND ----------

# MAGIC %md ## Create Service Principals

# COMMAND ----------

# DBTITLE 1,Get source service principals
s_service_principals = s_api.scim_service.get_service_principals()
s_service_principals

# COMMAND ----------

# DBTITLE 1,Clone service principals (w/o security)
for sp in s_service_principals:
  application_id = sp['applicationId']
  displayName = sp.get('displayName') or application_id

  if t_api.scim_service.get_service_principal_by_application_id(application_id):
    print('already exists:', application_id, displayName)
  else:
    print('create:', application_id, displayName)
    t_api.scim_service.create_service_principal(application_id, displayName)

# COMMAND ----------

# MAGIC %md ## Clone Groups

# COMMAND ----------

# DBTITLE 1,Get source groups
s_groups = s_api.scim_service.get_groups()
s_groups

# COMMAND ----------

# DBTITLE 1,Create groups (w/o security)
for group in s_groups:
  group_name = group['displayName']
  if t_api.scim_service.get_group_by_name(group_name):
    print('already exists:', group_name)
  else:
    print('create:', group_name)
    t_api.scim_service.create_group(group_name)

# COMMAND ----------

# DBTITLE 1,Compute object ID reference from source to target ids
#source id to target id mapping
xref = BetterSCIMService.get_group_membership_cross_workspace_mapping(s_api.scim_service, t_api.scim_service)
xref

# COMMAND ----------

# DBTITLE 1,Add members (users, service principals and groups) to groups
for group in s_groups:
  #remap members from source group to target members
  members = [
    xref[member['$ref']]
    for member in group['members']
  ]

  t_api.scim_service.add_members_to_group(group['displayName'], members)

# COMMAND ----------


