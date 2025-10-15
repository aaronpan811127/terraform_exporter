# Databricks notebook source
workspace_url = ""

# COMMAND ----------

import requests

def get_all_jobs(databricks_url):
    # Retrieve the API token from the notebook context
    token = dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiToken().getOrElse(None)

    # Set up the headers for the API request
    headers = {
        'Authorization': f'Bearer {token}',
        'Content-Type': 'application/json'
    }

    job_map = {}
    next_page_token = None

    while True:
        # Make the API request to get the list of jobs
        url = f'{databricks_url}/api/2.1/jobs/list'
        if next_page_token:
            url += f'?page_token={next_page_token}'

        response = requests.get(url, headers=headers)

        # Check if the request was successful
        if response.status_code == 200:
            data = response.json()
            jobs = data.get('jobs', [])
            # Create a map of job ID to job name
            job_map.update({job['job_id']: job['settings']['name'] for job in jobs})

            # Check if there is a next page
            next_page_token = data.get('next_page_token')
            if not next_page_token:
                break
        else:
            print(f"Error: {response.status_code} - {response.text}")
            break

    return job_map

def get_job_settings(databricks_url, job_id):
    # Retrieve the API token from the notebook context
    token = dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiToken().getOrElse(None)

    # Set up the headers for the API request
    headers = {
        'Authorization': f'Bearer {token}',
        'Content-Type': 'application/json'
    }

    # Make the API request to get the job settings
    url = f'{databricks_url}/api/2.1/jobs/get?job_id={job_id}'
    response = requests.get(url, headers=headers)

    # Check if the request was successful
    if response.status_code == 200:
        job_settings = response.json().get('settings', {})
        return job_settings
    else:
        print(f"Error: {response.status_code} - {response.text}")
        return {}

def update_job_pause_status(workspace_url, job_id, job_settings, action_type):
    # Retrieve the API token from the notebook context
    token = dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiToken().getOrElse(None)

    # Set up the headers for the API request
    headers = {
        'Authorization': f'Bearer {token}',
        'Content-Type': 'application/json'
    }

    # Determine the desired pause status based on the action_type
    if action_type == 'pause':
        desired_status = 'PAUSED'
    elif action_type == 'resume':
        desired_status = 'UNPAUSED'
    else:
        return (job_id, 'Invalid action type')

    # Check if the job has a schedule or trigger and update the pause status accordingly
    modified = False
    if 'schedule' in job_settings:
        if job_settings['schedule'].get('pause_status') != desired_status:
            job_settings['schedule']['pause_status'] = desired_status
            modified = True
    elif 'trigger' in job_settings:
        if job_settings['trigger'].get('pause_status') != desired_status:
            job_settings['trigger']['pause_status'] = desired_status
            modified = True
    else:
        print(f"{job_id} - Job does not have a schedule or trigger. No changes made.")
        return (job_id, 'Not modified')

    if not modified:
        return (job_id, 'Not modified')

    # Make the API request to update the job settings
    url = f'{workspace_url}/api/2.1/jobs/reset'
    payload = {
        'job_id': job_id,
        'new_settings': job_settings
    }
    response = requests.post(url, headers=headers, json=payload)

    # Check if the request was successful
    if response.status_code == 200:
        return (job_id, 'Modified')
    else:
        return (job_id, f"Error: {response.status_code} - {response.text}")

# Example usage
job_map = get_all_jobs(workspace_url)

# COMMAND ----------

import uuid
from datetime import datetime

generated_uuid = str(uuid.uuid1())
current_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
workspace_name = ""
mod_list = []
# ids_to_filter = {942}
# filtered_dict = {key: value for key, value in job_map.items() if key in ids_to_filter}
filtered_dict = job_map
for key, value in filtered_dict.items():
    job_settings = get_job_settings(workspace_url, key)
    job_id, message = update_job_pause_status(workspace_url, key, job_settings, 'pause')
    mod_list.append({
      'id' : generated_uuid,
      'job_id': job_id,
      'message': message,
      'workspace_name': workspace_name,
      'timestamp': current_time
    })
print(f"generated_uuid : {generated_uuid}")

# COMMAND ----------

df = spark.createDataFrame(mod_list)
df.display()
df.write.format("delta").mode("append").saveAsTable("hive_metastore.default.job_mod_history")

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from hive_metastore.default.job_mod_history order by timestamp desc, id, job_id