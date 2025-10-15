# Databricks notebook source
# MAGIC %md
# MAGIC # Lineage Analyis Framework
# MAGIC
# MAGIC This notebook aims to analyze the lineage of a table indicated by the user to understand its dependencies. The notebook brings information regarding the table indicated as: basic statistics table format, optimization history and data lineage.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Imports

# COMMAND ----------

from typing import List, Tuple
from pyspark.sql import functions as F
from pyspark.sql import DataFrame
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, LongType, BooleanType

# COMMAND ----------

# MAGIC %md
# MAGIC ## Widgets

# COMMAND ----------

dbutils.widgets.removeAll()
dbutils.widgets.text("catalog", "", "catalog")
dbutils.widgets.text("schema", "", "schema")
dbutils.widgets.text("table", "", "table")
dbutils.widgets.dropdown("max_depth", "1", ["1", "2", '3', "4", "5"], "max_depth")
dbutils.widgets.dropdown("analysis_days", "30", ["30", "60", '90', "120", "150", "180"], "analysis_days")
dbutils.widgets.dropdown("lineage_side", "upstream", ["upstream", "downstream", "both"], "lineage_side")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Variables 

# COMMAND ----------

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
table = dbutils.widgets.get("table")
max_depth = int(dbutils.widgets.get("max_depth"))
days = int(dbutils.widgets.get("analysis_days"))
lineage_side = dbutils.widgets.get("lineage_side")

table_full_name = f"""{catalog}.{schema}.{table}"""

# COMMAND ----------

# MAGIC %md
# MAGIC ## Function that builds the upstream lineage of the table indicated by the user 

# COMMAND ----------

def get_upstream_lineage(target_table: str, df: DataFrame, lineage: List[str] = [], depth: int = 1, max_depth: int = 1) -> List[Tuple[str, str,str, str, int, str, str, str, int]]:

    if depth <= max_depth:
        print("target_table = " + target_table)

        try:
            upstream_tables = (
                df.filter(f"target_table_full_name = '{target_table}' and event_date >= current_date - {days} ")
                .withColumn("depth", F.lit(depth))
                .withColumn("days", F.lit(days))
                .select("source_table_catalog","source_table_schema", "source_table_name", "source_path", "depth", "target_table_catalog", "target_table_schema", "target_table_name", "days")
                .drop_duplicates()
                .collect()
            )

            upstream_tables = list(map(lambda x: (x[0], x[1], x[2], x[3], x[4], x[5], x[6], x[7], x[8]), upstream_tables))

            print(upstream_tables)
            ret_lineage = list()
            if len(upstream_tables) > 0:
                for catalog, schema, table, _, _, _, _, target, _ in upstream_tables:
                    target_table_full_name = catalog + "." + schema + "." + table
                    print("target_table_full_name = " + target_table_full_name)
                    if table not in lineage: # avoid repetition within depth-1 branches
                        ret = get_upstream_lineage(target_table=target_table_full_name,df=df, lineage=lineage, depth=depth+1, max_depth=max_depth)
                        if ret != [()]:
                            ret_lineage += ret
                        lineage.append(target_table_full_name)
        except:
            return [()]

        if depth == 1: # last run
            if upstream_tables != [()]:
                if upstream_tables == []:
                    dbutils.notebook.exit("No data was loaded")

                # Add original target table as the final node in lineage
                source_table_catalog = upstream_tables[0][5]
                source_table_schema = upstream_tables[0][6]
                source_table_name = upstream_tables[0][7]
                source_table_full_name = source_table_catalog + "." + source_table_schema + "." + source_table_name
                source_path = (spark.sql(f"""select distinct source_path 
                                             from system.hms_to_uc_migration.table_access 
                                             where source_table_full_name = '{source_table_full_name}'
                                             and source_path is not null""")
                                    .collect()[0][0])

                final_lineage_node = [( 
                                        source_table_catalog,
                                        source_table_schema,
                                        source_table_name,
                                        source_path,
                                        0,
                                        None,
                                        None,
                                        None,
                                        days
                )]

                return final_lineage_node + upstream_tables + ret_lineage
            else:
                return ret_lineage

        return upstream_tables
    else:
        return [()]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Function that builds the downstream lineage of the table indicated by the user 

# COMMAND ----------

def get_downstream_lineage(source_table: str, df: DataFrame, lineage: List[str] = [], depth: int = -1, max_depth: int = -1) -> List[Tuple[str, str,str, str, int, str, str, str, int]]:

    if depth >= max_depth:
        print("source_table = " + source_table)

        try:
            downstream_tables = (
                df.filter(f"source_table_full_name = '{source_table}' and event_date >= current_date - {days} ")
                .withColumn("depth", F.lit(depth))
                .withColumn("days", F.lit(days))
                .select("source_table_catalog","source_table_schema", "source_table_name", "source_path", "depth", "target_table_catalog", "target_table_schema", "target_table_name", "days")
                .drop_duplicates()
                .collect()
            )

            downstream_tables = list(map(lambda x: (x[0], x[1], x[2], x[3], x[4], x[5], x[6], x[7], x[8]), downstream_tables))

            print(downstream_tables)
            ret_lineage = list()
            if len(downstream_tables) > 0:
                for catalog, schema, table, _, _, _, _, target, _ in downstream_tables:
                    source_table_full_name = catalog + "." + schema + "." + table
                    print("source_table_full_name = " + source_table_full_name)
                    if table not in lineage: # avoid repetition within depth-1 branches
                        ret = get_upstream_lineage(target_table=source_table_full_name,df=df, lineage=lineage, depth=depth-1, max_depth=max_depth)
                        if ret != [()]:
                            ret_lineage += ret
                        lineage.append(source_table_full_name)
        except:
            return [()]

        if depth == -1: # last run
            if downstream_tables != [()]:
                if downstream_tables == []:
                    dbutils.notebook.exit("No data was loaded")

                # Add original target table as the final node in lineage
                source_table_catalog = downstream_tables[0][0]
                source_table_schema = downstream_tables[0][1]
                source_table_name = downstream_tables[0][2]
                source_table_full_name = source_table_catalog + "." + source_table_schema + "." + source_table_name
                source_path = (spark.sql(f"""select distinct source_path 
                                             from system.hms_to_uc_migration.table_access 
                                             where source_table_full_name = '{source_table_full_name}'
                                             and source_path is not null""")
                                    .collect()[0][0])

                final_lineage_node = [( 
                                        source_table_catalog,
                                        source_table_schema,
                                        source_table_name,
                                        source_path,
                                        0,
                                        None,
                                        None,
                                        None,
                                        days
                )]

                return final_lineage_node + downstream_tables + ret_lineage
            else:
                return ret_lineage

        return downstream_tables
    else:
        return [()]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Function that performs lineage analysis of the table indicated by the user

# COMMAND ----------

def lineage_exec_analysis(table: str, lineage_table_name: str, max_depth: int) -> DataFrame:
    df = spark.table(lineage_table_name).cache()

    lineage = list()

    if lineage_side == "upstream" or lineage_side == "both":
        lineage = lineage + get_upstream_lineage(target_table=table, df=df, max_depth=max_depth)
    
    if lineage_side == "downstream" or lineage_side == "both":
        max_depth = max_depth * -1
        lineage = lineage + get_downstream_lineage(source_table=table, df=df, max_depth=max_depth)

    lineage = list(set(lineage) - set(())) # Remove any duplicates

    print("lineage")
    print(lineage)

    schema = StructType([StructField("source_table_catalog", StringType(), True),
                     StructField("source_table_schema", StringType(), True),
                     StructField("source_table_name", StringType(), True),
                     StructField("source_path", StringType(), True),
                     StructField("depth", IntegerType(), True),
                     StructField("target_table_catalog", StringType(), True),
                     StructField("target_table_schema", StringType(), True),
                     StructField("target_table_name", StringType(), True),
                     StructField("days", IntegerType(), True)
                    ])

    df_lineage = spark.createDataFrame(lineage, schema)  # Convert lineage list to a dataframe

    return df_lineage

# COMMAND ----------

# MAGIC %md
# MAGIC ## Function that obtains data from all files that are in a given folder

# COMMAND ----------

def get_dir_content(ls_path, base_path):

    for dir_path in dbutils.fs.ls(ls_path):
        if dir_path.isFile():
            df_dict = {}
            df_dict["full_path"] = dir_path.path
            df_dict["base_path"] = base_path
            df_dict["file_name"] = dir_path[1]
            df_dict["size"] = dir_path[2]
            yield df_dict
        elif dir_path.isDir() and ls_path != dir_path.path:
            yield from get_dir_content(dir_path.path, base_path)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Function that returns a DataFrame with all the information from the tables requested through another DataFrame sent by parameter

# COMMAND ----------

def create_df_data_table(data_table):

    table_list = list()
    list_types = ["delta", "parquet", "orc", "csv", "json", "text"]

    for catalog, schema, table, table_location in data_table.collect():
        table_searched = catalog + "." + schema + "." + table
        ismetastore = False
        partition = False

        try:
            desc_table = (spark.sql(f"desc extended {table_searched}")
                                .filter("col_name in ('Table Properties', 'Type', '# Partition Information')")
                                .select("data_type")
                                .withColumn("data_type",F.when(F.col("data_type").like("%delta.minReaderVersion%"),"delta") 
                                                    .when(F.col("data_type").like("%classification=parquet%"),"parquet")
                                                    .when(F.col("data_type").like("%classification=orc%"),"orc")
                                                    .when(F.col("data_type").like("%classification=csv%"),"csv")
                                                    .when(F.col("data_type").like("%classification=json%"),"json")
                                                    .when(F.col("data_type").like("%classification=text%"),"text")
                                                    .otherwise(F.col("data_type"))).collect())
            if desc_table[0][0] == "":
                partition = True
                if desc_table[1][0] in list_types: 
                    table_format = desc_table[1][0]
                    table_type = desc_table[2][0]
                else:
                    table_type = desc_table[1][0]
                    table_format = desc_table[2][0]
            else:
                if desc_table[0][0] in list_types: 
                    table_format = desc_table[0][0]
                    table_type = desc_table[1][0]
                else:
                    table_type = desc_table[0][0]
                    table_format = desc_table[1][0]

            ismetastore = True
        except:
            table_type = "EXTERNAL"
            table_format = "unknown"


        try:
            source_list = list(get_dir_content(table_location, table_location))
            source_df = spark.createDataFrame(source_list)

            if ismetastore == False:
                has_parquet, has_orc, has_csv, has_json, has_text, has_bin, has_partition = (source_df.withColumn("has_parquet", F.col("file_name").like("%.parquet%"))
                                                                                                .withColumn("has_orc", F.col("file_name").like("%.orc%"))
                                                                                                .withColumn("has_csv", F.col("file_name").like("%.csv%"))
                                                                                                .withColumn("has_json", F.col("file_name").like("%.json%"))
                                                                                                .withColumn("has_text", F.col("file_name").like("%.text%"))
                                                                                                .withColumn("has_bin", F.col("file_name").like("%.bin%"))
                                                                                                .withColumn("has_partition", F.col("full_path").like("%=%"))
                                                                                                .select(F.max("has_parquet").alias("has_parquet"), F.max("has_orc").alias("has_orc"), F.max("has_csv").alias("has_csv"),
                                                                                                        F.max("has_json").alias("has_json"), F.max("has_text").alias("has_text"), F.max("has_bin").alias("has_bin"),
                                                                                                        F.max("has_partition").alias("has_partition"))
                                                                                                .collect()[0])
                
                if((has_parquet == True and has_json == True) or (has_bin == True and has_json == True)):
                    table_format = "delta"
                elif(has_parquet == True):
                    table_format = "parquet"
                elif(has_orc == True):
                    table_format = "orc"
                elif(has_csv == True):
                    table_format = "csv"
                elif(has_json == True):
                    table_format = "json"
                elif(has_text == True):
                    table_format = "text"

                partition = has_partition

                if ((has_partition == False) and (table_format == "delta")):
                    try:
                        spark.sql(f"""SHOW PARTITIONS delta.`{table_location}`""")
                        partition = True
                    except:
                        partition = False

            count_files, total_size_files, avg_size_files = (source_df.groupBy("base_path")
                                                                    .agg(F.count("file_name").alias("count_files"), 
                                                                        F.round(F.sum("size") / 1e6, 2).alias("total_size_files"), 
                                                                        F.round(F.avg("size") / 1e6, 2).alias("avg_size_files"))
                                                                    .select("count_files", "total_size_files", "avg_size_files").collect()[0])
            
            quant_optimize = 0
            quant_vacuum = 0

            if(table_format == "delta"):
                try:
                    quant_optimize, quant_vacuum = (spark.sql("desc history {table_searched}")
                                                        .withColumn("optimize", F.when(F.col("operation") == "OPTIMIZE",1,).otherwise(0))
                                                        .withColumn("vacuum",   F.when(F.col("operation") == "VACUUM",1).otherwise(0))
                                                        .select(F.sum("optimize").alias("quant_optimize"), F.sum("vacuum").alias("quant_vacuum")).collect()[0])
                except:
                    quant_optimize = 0
                    quant_vacuum = 0

            df_dict = {}
            df_dict['source_table_catalog'] = catalog
            df_dict['source_table_schema'] = schema
            df_dict['source_table_name'] = table
            df_dict['table_type'] = table_type
            df_dict['table_format'] = table_format
            df_dict['source_path'] = table_location
            df_dict['is_in_metastore'] = ismetastore
            df_dict['count_files'] = count_files
            df_dict['total_size_files'] = total_size_files
            df_dict['avg_size_files'] = avg_size_files
            df_dict['quant_optimize'] = quant_optimize
            df_dict['quant_vacuum'] = quant_vacuum
            df_dict['partition'] = partition
            table_list.append(df_dict)
        except:
            table_type = "unknown"
            table_format = "unknown"
            df_dict = {}
            df_dict['source_table_catalog'] = catalog
            df_dict['source_table_schema'] = schema
            df_dict['source_table_name'] = table
            df_dict['table_type'] = table_type
            df_dict['table_format'] = table_format
            df_dict['source_path'] = None
            df_dict['is_in_metastore'] = None
            df_dict['count_files'] = None
            df_dict['total_size_files'] = None
            df_dict['avg_size_files'] = None
            df_dict['quant_optimize'] = None
            df_dict['quant_vacuum'] = None
            df_dict['partition'] = None
            table_list.append(df_dict)

    schema = StructType([
                        StructField("source_table_catalog", StringType(), True),
                        StructField("source_table_schema", StringType(), True),
                        StructField("source_table_name", StringType(), True),
                        StructField("table_type", StringType(), True),
                        StructField("table_format", StringType(), True),
                        StructField("source_path", StringType(), True),
                        StructField("is_in_metastore", BooleanType(), True),
                        StructField("count_files", LongType(), True),
                        StructField("total_size_files", DoubleType(), True),
                        StructField("avg_size_files", DoubleType(), True), 
                        StructField("quant_optimize", LongType(), True),
                        StructField("quant_vacuum", LongType(), True),
                        StructField("partition", BooleanType(), True)
                        ])

    return spark.createDataFrame(table_list, schema)    

# COMMAND ----------

# MAGIC %md
# MAGIC ## Performing lineage analysis and obtaining results related to the table indicated by the user

# COMMAND ----------


lineage = lineage_exec_analysis(table=table_full_name, lineage_table_name="system.hms_to_uc_migration.table_access", max_depth=max_depth)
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
