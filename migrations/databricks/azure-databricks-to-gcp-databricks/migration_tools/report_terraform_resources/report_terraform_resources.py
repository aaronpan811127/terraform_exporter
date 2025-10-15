import hcl2
import os
import argparse

##Usage
# python report_terraform_resources.py /path/to/terraform/configs --debug

# Setup command line argument parsing
parser = argparse.ArgumentParser(description='Process Terraform configuration files.')
parser.add_argument('config_directory', type=str, help='The directory containing Terraform configuration files')
parser.add_argument('--debug', action='store_true', help='Print debug information')
args = parser.parse_args()

# Assign the debug flag and config_directory based on command line arguments
debug_mode = args.debug
config_directory = args.config_directory

# Dynamically listing Terraform configuration files in the specified directory
source_files = [f for f in os.listdir(config_directory) if f.endswith('.tf')]

terraform_resource_type_mapping = {
    "databricks_cluster_policy": "name",
    "databricks_instance_pool": "instance_pool_name",
    "databricks_global_init_script": "name",
    "databricks_dbfs_file": "path",
    "databricks_sql_query": "name",
    "databricks_sql_endpoint": "name",
    "databricks_sql_widget": "title",
    "databricks_sql_visualization": "name",
    "databricks_sql_dashboard": "name",
    "databricks_sql_alert": "name",
    "databricks_notebook": "path",
    "databricks_workspace_file": "path",
    "databricks_cluster": "cluster_name",
    "databricks_job": "name",
}

terraform_resource_type_skip_list = [
    "databricks_sql_global_config",
    "databricks_workspace_conf",
]

# CSV header
print(f"source_system;resource_type;resource_name;source_system_resource_id")

for source_file_name in source_files:
    source_file_path = os.path.join(config_directory, source_file_name)
    with open(source_file_path, 'r') as file:
        file_content = file.read()
        try:
            resources_dict = hcl2.loads(file_content)["resource"]
        except KeyError:
            if debug_mode:
                print(f"Warning: No 'resource' key found in {source_file_name}. Skipping this file.")
            continue

    for resource_dict in resources_dict:
        for terraform_resource_type, values in resource_dict.items():
            if terraform_resource_type in terraform_resource_type_skip_list:
                continue

            resource_name_key = terraform_resource_type_mapping.get(terraform_resource_type)
            if not resource_name_key:
                if debug_mode:
                    print(f"Warning: {terraform_resource_type} terraform_resource_type not found in terraform_resource_type_mapping. Working file: {source_file_name}")
                continue

            for terraform_resource_name, attributes in values.items():
                resource_name = attributes.get(resource_name_key, f"<no_{resource_name_key}_available>")
                print(f"terraform;{terraform_resource_type};{resource_name};{terraform_resource_name}")
