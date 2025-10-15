# Databricks notebook source
# MAGIC %run ./00-config

# COMMAND ----------

# Imports
import requests
import zipfile
import os

# COMMAND ----------

#Download Terraform
def download_terraform(url, filename):
    """
    Download Terraform from the given URL and save it to the specified filename.
    """
    response = requests.get(url)
    response.raise_for_status()  # Raises an HTTPError for bad responses

    with open(filename, "wb") as f:
        f.write(response.content)
    print(f"Terraform downloaded successfully and saved as {filename}")

download_terraform(terraform_url, terraform_filename)
download_terraform(terraform_exporter_url, terraform_exporter_filename)

# COMMAND ----------

# Install Terraform
def unzip_file(zip_path, extract_to, zipped_file_name, output_file_name):
    """
    Unzip only files with a 'terraform' prefix from the specified zipfile into the given directory.
    """
    with zipfile.ZipFile(zip_path, 'r') as zip_ref:
        # Get a list of all files in the zip
        all_files = zip_ref.namelist()
        # Extract file to the specified directory without preserving the directory structure
        file_data = zip_ref.read(zipped_file_name)
        # Define the path to save the extracted file
        output_file_path = os.path.join(extract_to, os.path.basename(output_file_name))
        # Write the extracted file to the new location
        with open(output_file_path, 'wb') as output_file:
            output_file.write(file_data)
        # Set the file's permissions to 755 (rwxr-xr-x)
        os.chmod(output_file_path, 0o755)
        print(f"Extracted Terraform files: {output_file_path}")

unzip_file(terraform_filename, terraform_extract_to, "terraform", "terraform")
unzip_file(terraform_exporter_filename, terraform_extract_to,f"terraform-provider-databricks_v{terraform_exporter_version}", "terraform-provider-databricks")


# COMMAND ----------

# Clean up
def install_cleanup(file_path):
    try:
        os.remove(file_path)
        print(f"File '{file_path}' deleted successfully.")
    except FileNotFoundError:
        print(f"File '{file_path}' not found.")

# Terraform clean up
install_cleanup(terraform_filename)

# Terraform exporter clean up
install_cleanup(terraform_exporter_filename)
