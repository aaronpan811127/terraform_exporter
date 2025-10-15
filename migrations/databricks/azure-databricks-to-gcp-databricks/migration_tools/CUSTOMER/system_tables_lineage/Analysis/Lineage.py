# Databricks notebook source
# MAGIC %md
# MAGIC ## Imports

# COMMAND ----------

from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %md
# MAGIC ## Widgets

# COMMAND ----------

dbutils.widgets.removeAll()
dbutils.widgets.text("catalog", "", "catalog")
dbutils.widgets.text("schema", "", "schema")
dbutils.widgets.text("table", "", "table")
dbutils.widgets.text("source_lineage_table", "system.hms_to_uc_migration.table_access", "source_lineage_table")
dbutils.widgets.dropdown("max_depth", "1", ["1", "2", '3', "4", "5"], "max_depth")
dbutils.widgets.dropdown("analysis_days", "5", ["5", "15", "30", "60", '90', "120", "150", "180"], "analysis_days")
dbutils.widgets.dropdown("lineage_side", "upstream", ["upstream", "downstream", "both"], "lineage_side")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Variables 

# COMMAND ----------

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
table = dbutils.widgets.get("table")
source_lineage_table = dbutils.widgets.get("source_lineage_table")
max_depth = int(dbutils.widgets.get("max_depth"))
days = int(dbutils.widgets.get("analysis_days"))
lineage_side = dbutils.widgets.get("lineage_side")

table_full_name = f"""{catalog}.{schema}.{table}"""

# COMMAND ----------

# MAGIC %md
# MAGIC ## Import utils notebook

# COMMAND ----------

# MAGIC %run ./lineage_utils

# COMMAND ----------

# MAGIC %md
# MAGIC ## Performing lineage analysis and obtaining results related to the table indicated by the user

# COMMAND ----------


lineage = lineage_exec_analysis(table=table_full_name, lineage_table_name=source_lineage_table, source_lineage_table=source_lineage_table, days=days, max_depth=max_depth, lineage_side=lineage_side)
info_tables = create_df_data_table(lineage.select("source_table_catalog", "source_table_schema", "source_table_name", "source_path"))
analyze_table = (lineage.drop("source_path")
                        .join(info_tables, ["source_table_catalog", "source_table_schema", "source_table_name"], "inner")
                        .select("depth", "source_table_catalog", "source_table_schema", "source_table_name", "source_path", "is_in_metastore", "table_format", "table_type", "count_files", "avg_size_files", "total_size_files", "quant_optimize", "quant_vacuum", "partition", "target_table_catalog", "target_table_schema", "target_table_name")
                        .withColumnRenamed("avg_size_files", "avg_size_files (MB)")
                        .withColumnRenamed("total_size_files", "total_size_files (MB)")
                        .orderBy(F.col("depth"), F.col("target_table_name"))
                        .filter("(source_table_catalog is not null and target_table_name is not null and depth != 0) or (source_table_catalog is not null and depth == 0)")
                        .dropDuplicates())

display(analyze_table)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Chart showing dependencies between tables (lineage)

# COMMAND ----------

import pandas as pd
import plotly.graph_objects as go

import pandas as pd
import plotly.graph_objects as go
from pyspark.sql.functions import collect_list
from operator import itemgetter
from pyspark.sql.window import Window

max_seq_col = F.max("depth").over(Window.orderBy(F.lit(1)))

pandas_df = (analyze_table.filter("depth != 0")
                          .withColumn("inverse_depth", F.lit(None)) 
                          .withColumn("inverse_depth", max_seq_col + 1 - F.col("depth"))
                          .withColumn("target_table", F.concat(F.col("target_table_schema"), F.lit("."), F.col("target_table_name")))
                          .withColumn("source_table", F.concat(F.col("source_table_schema"), F.lit("."), F.col("source_table_name")))
                          .select("target_table", "source_table", "inverse_depth")
                          .toPandas())

def find_dependencies(df, current_table, seen_tables=None):
    if seen_tables is None:
        seen_tables = set()
    dependents = df[df['target_table'] == current_table]['source_table'].tolist()
    for dependent in dependents:
        if dependent not in seen_tables: 
            seen_tables.add(dependent)
            find_dependencies(df, dependent, seen_tables)
    return list(seen_tables)

all_tables = pd.concat([pandas_df['target_table'], pandas_df['source_table']]).unique().tolist()
label_to_idx = {label: idx for idx, label in enumerate(all_tables)}

sources = []
targets = []
values = []

for _, row in pandas_df.iterrows():
    source_idx = label_to_idx[row['target_table']]
    target_idx = label_to_idx[row['source_table']]
    sources.append(source_idx)
    targets.append(target_idx)
    values.append(row['inverse_depth'])

fig = go.Figure(data=[go.Sankey(
    node=dict(
      pad=15,
      thickness=20,
      line=dict(color="black", width=0.5),
      label=all_tables,
    ),
    link=dict(
      source=sources, 
      target=targets, 
      value=values    
    ))])

fig.update_layout(title_text="Data Lineage Chart", font_size=10)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Analize table with job id

# COMMAND ----------


df_source_lineage = (spark.read.table(source_lineage_table)
                               .filter(f"event_date >= current_date - {days} and source_table_name is not null and entity_id is not null")
                               .select("source_table_catalog", "source_table_schema", "source_table_name", "entity_id", "entity_run_id")
                               .distinct())

df_result = (df_source_lineage.join(analyze_table, ["source_table_catalog", "source_table_schema", "source_table_name"], "inner")
                              .select("depth", "source_table_catalog", "source_table_schema", "source_table_name", "source_path", "entity_id", "entity_run_id",
                                       "is_in_metastore", "table_format", "table_type", "count_files", "avg_size_files (MB)", "total_size_files (MB)", "quant_optimize", "quant_vacuum", "partition", "target_table_catalog", "target_table_schema", "target_table_name")
                              .withColumnRenamed("entity_id", "job_id")
                              .withColumnRenamed("entity_run_id", "job_run_id")
                              .dropDuplicates())

display(df_result.drop("job_run_id")
                 .dropDuplicates()
                 .orderBy(F.col("depth")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Analize table with job id and job run id

# COMMAND ----------

display(df_result)
