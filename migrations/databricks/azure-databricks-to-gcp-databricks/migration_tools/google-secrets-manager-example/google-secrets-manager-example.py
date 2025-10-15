# Databricks notebook source
pip install google-cloud google-cloud-secret-manager google-crc32c

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# GCP project in which to store secrets in Secret Manager.
project_id = "dev-CUSTOMER-dataenggandgov"

# ID of the secret to create.
secret_id = "databricks-migration-azure-container-data-gov-general-delta"

def get_latest_secret(project_id: str, secret_id: str):
    """
    Get information about the given secret. This only returns metadata about
    the secret container, not any secret material.
    """

    # Import the Secret Manager client library.
    from google.cloud import secretmanager
    import google_crc32c

    # Create the Secret Manager client.
    client = secretmanager.SecretManagerServiceClient()

    # Build the resource name of the secret.
    parent = client.secret_path(project_id, secret_id)

    #get the most recent secrets version
    secret_versions = client.list_secret_versions(request={"parent": parent})
    secret_versions_latest_id = secret_versions.versions[0].name

    # Access the secret version.
    response = client.access_secret_version(request={"name": secret_versions_latest_id})

    # Verify payload checksum.
    crc32c = google_crc32c.Checksum()
    crc32c.update(response.payload.data)
    if response.payload.data_crc32c != int(crc32c.hexdigest(), 16):
        raise("Data corruption detected.")

    secret = response.payload.data.decode("UTF-8")
    return secret


# COMMAND ----------

secret = get_latest_secret(project_id, secret_id)
