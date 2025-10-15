# Databricks notebook source
# MAGIC %run ../00-config

# COMMAND ----------

import pyspark.sql.functions as F

# COMMAND ----------

def src_tables_to_compare(checkpoint_migration_database: str, workspace: str, workspace_url: str, gcp_project_id: str, gcp_workspace_secret_key: str):
    df = spark.sql(f"""
                select database, name, transfer_target_paramenter, folder_location, mount_point, source_list from 
                {checkpoint_migration_database}
                where 
                """)

    df = df.withColumn(
        "workspace", F.lit(workspace)
    ).withColumn(
        "workspace_url", F.lit(workspace_url)
    )

    df_src_tables_to_compare = (
        df
        .withColumn("table", F.concat("database", F.lit("."), "name"))
        .withColumnRenamed("transfer_target_paramenter", "gcp_location")
        .withColumn("azure_location", F.replace("folder_location",search=F.concat("mount_point", F.lit("/")), replace=F.lit("")))
        .withColumn("storage_account_name", F.split(F.col("source_list")[1],"\.")[0])
        .withColumn("container_name", F.col("source_list")[0])
        .withColumn("gcp_project_id", F.lit(gcp_project_id))
        .withColumn("gcp_sas_token_secret_key", F.concat(F.lit("databricks-migration-azure-container-"), "container_name"))
        .withColumn("gcp_workspace_secret_key", F.lit(gcp_workspace_secret_key))
    ).select(
        "workspace",
        "table",
        "gcp_location",
        "azure_location",
        "storage_account_name",
        "container_name",
        "gcp_project_id",
        "gcp_sas_token_secret_key",
        "workspace_url",
        "gcp_workspace_secret_key"
    )

    return df_src_tables_to_compare

# COMMAND ----------

cluster_conf = {
    "spark_version": "13.3.x-scala2.12",
    "spark_conf": {
        "spark.hadoop.datanucleus.fixedDatastore": "false",
        "spark.hadoop.javax.jdo.option.ConnectionDriverName": "org.apache.derby.jdbc.EmbeddedDriver",
        "spark.hadoop.javax.jdo.option.ConnectionURL": "jdbc:derby:memory:myInMemDB;create=true",
        "spark.hadoop.javax.jdo.option.ConnectionUserName": "hiveuser",
        "spark.hadoop.javax.jdo.option.ConnectionPassword": "hivepass",
        "spark.hadoop.datanucleus.autoCreateSchema": "true",
        "spark.databricks.sql.initial.catalog.name": "main",
        "spark.hadoop.datanucleus.autoCreateTables": "true",
        "spark.sql.catalogImplementation": "hive"
    },
    "spark_env_vars": {
        "PYSPARK_PYTHON": "/databricks/python3/bin/python3"
    },
    "enable_elastic_disk": "true",
    "init_scripts": [],
    "enable_local_disk_encryption": "false",
    "data_security_mode": "SINGLE_USER",
    "runtime_engine": "PHOTON",
    "gcp_attributes": {
        "use_preemptible_executors": "false",
        #DEV "google_service_account": "databricks-migration-sa@dev-CUSTOMER.iam.gserviceaccount.com",
        "availability": "ON_DEMAND_GCP",
        "zone_id": "auto"
    },
    "node_type_id": "e2-standard-4",
    "driver_node_type_id": "e2-standard-4",
    "ssh_public_keys": [],
    # "custom_tags": {
    #     "workspacename": "stg-us-CUSTOMER-data-engg",
    #     "gcpprojectid": "stg-CUSTOMER-dataenggandgov",
    #     "costcenter": "US08495",
    #     "teamname": "SA-DETSO-DSS-Data-Engineering-CUSTOMER",
    #     "trproductid": "4043",
    #     "notificationdistlist": "CUSTOMER.wal-mart.com",
    #     "workspaceid": "77245339574220",
    #     "ssp": "SSP00002090",
    #     "environment": "stg",
    #     "owner": "USER_at_CUSTOMER.com",
    #     "apmid": "XYZ"
    # },
    #DEV "policy_id": "XYZ",
    #STG Small_Job_Policy "policy_id": "XYXZ",
    "policy_id": gcp_cluster_policy_id,
    #PROD "policy_id": "0010A02B0167F0B6",
    "autoscale": {
        "min_workers": 2,
        "max_workers": 2
    },

}

# COMMAND ----------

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
