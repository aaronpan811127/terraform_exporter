import sys
import pandas as pd
import hcl2
import os
import json

def ensure_directory_exists(directory):
    """Ensure the specified directory exists, create it if it does not."""
    if not os.path.exists(directory):
        os.makedirs(directory)

def read_file(file_path, sheet_name=None):
    """Read a file based on its extension, forcing all columns to be strings."""
    if file_path.endswith(".csv"):
        return pd.read_csv(file_path, dtype=str)
    elif file_path.endswith(".xlsx") or file_path.endswith(".xls"):
        # Use the specified sheet name for Excel files, forcing all columns to be strings
        return pd.read_excel(file_path, sheet_name=sheet_name, dtype=str)
    else:
        raise ValueError("Unsupported file type. Only .csv, .xlsx, and .xls are supported.")

def filter_terraform_files(source_dir, dest_dir_name, resource_ids):
    """Filter Terraform files based on resource IDs."""
    dest_dir = os.path.join(source_dir, dest_dir_name)
    ensure_directory_exists(dest_dir)
    for filename in os.listdir(source_dir):
    #for filename in ["sql-endpoints.tf"]:
    #for filename in ["policies.tf"]:
        if filename.endswith(".tf"):
            source_path = os.path.join(source_dir, filename)
            dest_path = os.path.join(dest_dir, filename)
            dest_path = f"{dest_path}.json"
            with open(source_path, "r") as source_file:
                content = source_file.read()
                parsed_content = hcl2.loads(content)
                filtered_content = {"resource": []}
                
                for rt in parsed_content.get("resource", {}):
                    resource_type = list(rt.keys())[0]
                    current_resource = rt[resource_type]
                    
                    # for current_resource in parsed_content_list:
                    for resource_name, resource_body in current_resource.items():
                        if resource_name in resource_ids:
                            filtered_content["resource"].append({resource_type: {resource_name: resource_body}})
                if filtered_content == {"resource": []}:
                    continue
                with open(dest_path, "w") as dest_file:
                    print(json.dumps(filtered_content, indent=4), file=dest_file)

# Adjust these paths and filenames as needed
csv_or_excel_path = "CUSTOMER-resources-to-import_dev-data-engg-gov.xlsx"  # Adjust as necessary
source_directory = "./"  # Adjust as necessary
destination_directory_name = "terraform-filtered-resources"  # Name of the destination directory to be created inside the source directory

# Specify the sheet name for Excel files
sheet_name = "Terraform" if csv_or_excel_path.endswith(".xlsx") or csv_or_excel_path.endswith(".xls") else None

# Read resource IDs from CSV/Excel, specifying the sheet name for Excel files
df = read_file(csv_or_excel_path, sheet_name=sheet_name)

# Filter the DataFrame for rows where "Should be imported?" is "yes"
df_filtered = df[df["Should be imported?"].str.lower() == "yes"]
if df_filtered.empty:
    print(f"No resources to be imported in the file: {csv_or_excel_path}")
    sys.exit(1)
resource_ids = df_filtered["source_system_resource_id"].tolist()

# Filter and write Terraform files
filter_terraform_files(source_directory, destination_directory_name, resource_ids)