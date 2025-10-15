# Databricks notebook source
# MAGIC %md
# MAGIC ## Workaround: Delete missing databases in UC

# COMMAND ----------

# MAGIC %run ./00-config

# COMMAND ----------

import pyspark.sql.functions as F

# COMMAND ----------

df = spark.read.format("delta").load(gcp_checkpoint_migration_database).where(F.col("does_location_exists") == False)

# COMMAND ----------

databases = df.select("database","name").collect()

# COMMAND ----------

missing_tables = []
for db in databases:
    database = f"`dev-us-CUSTOMER-data-engg`.{db.database}.{db.name}"
    sql = f"select * from {database} limit 1"
    try:
        spark.sql(sql)
    except Exception as e:
        missing_tables.append({"table": database, "error": str(e).replace("'","\'")})


# COMMAND ----------

spark.createDataFrame(missing_tables).write.format("delta").saveAsTable("`dev-us-CUSTOMER-data-engg`.`databricks-migration`.missing_tables_20140402")

# COMMAND ----------

drop_missing_tables = []
for db in databases:
    database = f"`dev-us-CUSTOMER-data-engg`.{db.database}.{db.name}"
    sql = f"drop table if exists {database}"
    try:
        spark.sql(sql)
        print(sql)
    except Exception as e:
        drop_missing_tables.append({"table": database, "error": str(e).replace("'","\'")})


# COMMAND ----------

print(len(drop_missing_tables))
