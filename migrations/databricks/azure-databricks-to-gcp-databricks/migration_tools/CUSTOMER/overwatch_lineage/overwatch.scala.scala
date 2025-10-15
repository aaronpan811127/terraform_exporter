// Databricks notebook source
// MAGIC %md
// MAGIC * Requires Overwatch JAR on Cluster

// COMMAND ----------

// MAGIC %python
// MAGIC
// MAGIC import time
// MAGIC import json
// MAGIC
// MAGIC print("Waiting for overwatch libraries...")
// MAGIC time.sleep(60)

// COMMAND ----------

// DBTITLE 1,Input Parameters
dbutils.widgets.text("orgId", "")
dbutils.widgets.text("fromDate", "")
dbutils.widgets.text("untilDate", "")
dbutils.widgets.text("overwatchDbName", "")
dbutils.widgets.text("maxNodeDepth", "200")

// COMMAND ----------

// DBTITLE 1,Global Variables
val ORGIDS = Array(dbutils.widgets.get("orgId")) // PUT ORGANIZATION_ID HERE
val FROMDATE = dbutils.widgets.get("fromDate") // yyyy-MM-dd
val UNTILDATE = dbutils.widgets.get("untilDate")  // yyyy-MM-dd
val OVERWATCHETLDB = dbutils.widgets.get("overwatchDbName") //

private def getCoresPerWorker: Int = sc.parallelize("1", 1)
  .map(_ => java.lang.Runtime.getRuntime.availableProcessors).collect()(0)

private def getNumberOfWorkerNodes: Int = sc.statusTracker.getExecutorInfos.length - 1

val CORECOUNT = getCoresPerWorker * getNumberOfWorkerNodes
val REPARTITION_FACTOR = CORECOUNT * 6
val MAXNODEDEPTH = dbutils.widgets.get("maxNodeDepth").toInt // how deep into the plan to go before breaking out. Used to prevent JVM overflow on array size.

// COMMAND ----------

// DBTITLE 1,Unpack Functions
import scala.collection.mutable
import scala.collection.mutable.ListBuffer
import org.apache.spark.sql.{Column, Row, DataFrame}
import org.apache.spark.sql.expressions.UserDefinedFunction
import org.apache.spark.sql.SparkSession
import com.databricks.labs.overwatch.utils._
import com.databricks.labs.overwatch.pipeline.TransformFunctions._
import org.apache.spark.sql.functions._
import org.apache.spark.sql.functions.{udf => sparkUdf}
import scala.util.{Failure, Success, Try}
import org.apache.spark.sql.types._
import org.apache.log4j.{Level, Logger}

class MaxDepthException(s: String) extends Exception(s) {}

case class BaseSparkPlan(depth: Int, estRowcount: Long, nodeName: String, simpleString: String,
                         var mBatched: String, var mDataFilters: String, var mFormat: String,
                         var mLocation: String, var mPartitionFilters: String, var mPushedFilters: String,
                         var mReadSchema: String,
                         var metrics: Array[Metrics]) {
  def this(depth: Int, estRowcount: Long, nodeName: String, simpleString: String) {
    this(depth, estRowcount, nodeName, simpleString, "", "", "", "", "", "", "", Array.empty[Metrics])
  }

  def this(depth: Int, estRowcount: Long, nodeName: String, simpleString: String, metrics: Array[Metrics]) {
    this(depth, estRowcount, nodeName, simpleString, "", "", "", "", "", "", "", metrics)
  }

}

case class Metrics(accumulatorId: Long, metricType: String, name: String)

  def containsField(element: Row, fieldName: String): Boolean = {
    val elementExists = Try[Boolean] {
      element.fieldIndex(fieldName)
      true
    }
    elementExists match {
      case Success(_) => true
      case Failure(_) => false
    }
  }
  def handleEstRowCount(row: Row): Long = {
    val indexOfEstRowCount: Int = row.fieldIndex("estRowCount")
    //is the row count null
    if (row.isNullAt(indexOfEstRowCount)) {
      0
    } else {
      row.schema.fields.find(p => p.name == "estRowCount").get.dataType match {
        case LongType => row.getAs[Long]("estRowCount")
        case _ => row.getDecimal(indexOfEstRowCount).longValue()
      }

    }
  }

def createChild(row: Row, level: Int): BaseSparkPlan = {
  val a = row.getAs[String]("nodeName")
  val b = row.getAs[String]("simpleString")
  val basePlan = if (containsField(row, "estRowCount")) {
    val indexOfEstRowCount:Int = row.fieldIndex("estRowCount")
    var estRowCount = handleEstRowCount(row)
    new BaseSparkPlan(estRowcount = estRowCount, depth = level, nodeName = a, simpleString = b)
  } else {
    new BaseSparkPlan(estRowcount = -1, depth = level, nodeName = a, simpleString = b)
  }
  val metricsArray = if (containsField(row, "metrics")) {
    //parse metrics
    val metricsRows = row.getAs[mutable.WrappedArray[Row]]("metrics").toList
    val metricsCollection: List[Metrics] = metricsRows.map(m => {
      Metrics(accumulatorId = m.getAs[Long]("accumulatorId"), metricType = m.getAs[String]("metricType"), name = m.getAs[String]("name"))
    })
    metricsCollection.toArray
  } else (Array.empty[Metrics])

  basePlan.metrics = metricsArray
  if (containsField(row, "metadata")) {
    val metadataRow = row.getAs[Row]("metadata")
    basePlan.mBatched = if(metadataRow.schema.fieldNames.contains("Batched")){
                              metadataRow.getAs[String]("Batched")
                            } else {
                              "null"
                            }
    basePlan.mDataFilters = if(metadataRow.schema.fieldNames.contains("DataFilters")){
                              metadataRow.getAs[String]("DataFilters")
                            } else {
                              "null"
                            }
    basePlan.mFormat = if(metadataRow.schema.fieldNames.contains("Format")){
                              metadataRow.getAs[String]("Format")
                            } else {
                              "null"
                            }
    basePlan.mLocation = if(metadataRow.schema.fieldNames.contains("Location")){
                              metadataRow.getAs[String]("Location")
                            } else {
                              "null"
                            }
  }
  basePlan
}

 // commented to test
 def parseChildren(arr: List[Row], maxDepth: Int, accList: ListBuffer[BaseSparkPlan], level: Int, quarantinePath: Option[String] = None): Array[BaseSparkPlan] = {
   try {
     val size = arr.size
     var levelX = level
     println(s"level of depth = $levelX")
     arr.foreach { row =>
       if (levelX > maxDepth) throw new MaxDepthException("max depth exceeded") // todo -- add to quarantine
       accList += createChild(row, level)
       if (containsField(row, "children")) {
         levelX = levelX + 1
         val childrenRow = row.getAs[mutable.WrappedArray[Row]]("children").toList
         parseChildren(childrenRow, maxDepth, accList, levelX)
       }
     }
     accList.toArray
   } catch {
     case e: MaxDepthException =>
       val logger: Logger = Logger.getLogger(this.getClass)
       logger.log(Level.ERROR, "max depth exceeded nulling row")
       Array[BaseSparkPlan]()
     case e: Throwable => Array[BaseSparkPlan]() // todo add exception tracking in BasePlan for errored rows
   }
 }
 def parseChildrenUDF: UserDefinedFunction = spark.udf.register("childParse", (arr: Seq[Row]) => parseChildren(arr.toList, MAXNODEDEPTH, new ListBuffer[BaseSparkPlan], 0))

// // test code
//def parseChildren(arr: List[Row], maxDepth: Int, accList: ListBuffer[BaseSparkPlan], currentDepth: Int, quarantinePath: Option[String] = None): Array[BaseSparkPlan] = {
//  if (currentDepth > maxDepth) {
//    val logger: Logger = Logger.getLogger(getClass.getName)
//    logger.error("Maximum depth exceeded, adjusting your maxDepth might be necessary.")
//    return Array.empty[BaseSparkPlan] // Consider handling quarantine logic here if needed.
//  }
//
//  arr.foreach { row =>
//    try {
//      // Directly pass currentDepth + 1 to recursive calls without modifying it for siblings
//      accList += createChild(row, currentDepth)
//      if (containsField(row, "children")) {
//        val childrenRow = row.getAs[mutable.WrappedArray[Row]]("children").toList
//        parseChildren(childrenRow, maxDepth, accList, currentDepth + 1, quarantinePath)
//      }
//    } catch {
//      case e: MaxDepthException =>
//        val logger: Logger = Logger.getLogger(getClass.getName)
//        logger.error("Encountered MaxDepthException: " + e.getMessage)
//        // Implement quarantine logic as needed
//      case e: Throwable =>
//        val logger: Logger = Logger.getLogger(getClass.getName)
//        logger.error("Encountered an unexpected error: ", e)
//        // Optionally, implement additional error handling or quarantine logic here
//    }
//  }
//  accList.toArray
//}
//
//def parseChildrenUDF: UserDefinedFunction = {
//    // Use the aliased `sparkUdf` to avoid the naming conflict
//    val parseChildrenUDF = sparkUdf((arr: Seq[Row]) => parseChildren(arr.toList, MAXNODEDEPTH, new ListBuffer[BaseSparkPlan], 0))
//    spark.udf.register("childParse", parseChildrenUDF)
//    parseChildrenUDF
//  }
// test code end

def getChildDepth(dfSchema: StructType, counter: Int = 0): Int = {

  dfSchema.fields.map(f => {
    f.dataType match {
      case dt: ArrayType =>
        if (dt.elementType.isInstanceOf[StructType]) getChildDepth(dt.elementType.asInstanceOf[StructType], counter + 1)
        else 0
      case dt: StructType =>
        getChildDepth(dt)
      case _ => counter
    }
  }).max
}

// COMMAND ----------

// DBTITLE 1,Misc Optimizations
spark.conf.set("spark.sql.caseSensitive", "true")
spark.conf.set("spark.sql.files.maxPartitionBytes", 1024*1024*16) // perf -- reduce work per worker -- major explosion
spark.conf.set("spark.databricks.delta.properties.defaults.autoOptimize.optimizeWrite", true) // allows us to skip the intermediate persist

// COMMAND ----------

// DBTITLE 1,Read raw logs to obtain dag node level logs
// custom setup
import org.apache.spark.util.SerializableConfiguration
import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.sql.expressions.Window

def pathExistsPar(name: String, conf: SerializableConfiguration): Boolean = {
  val fs = new Path(name).getFileSystem(conf.value)
  fs.exists(new Path(name))
}

def checkColumnsExist(df: DataFrame, columnNames: Seq[String]): Boolean = {
  columnNames.forall(df.columns.contains)
}

val hadoopConf = new SerializableConfiguration(spark.sparkContext.hadoopConfiguration)

if(!(spark.catalog.tableExists(s"${OVERWATCHETLDB}.spark_events_processedFiles"))){
  print("Table overwatch_etl.spark_events_processedFiles doesn't exist, thus existing the job due to missing data")
  dbutils.notebook.exit("success")
}

// read to obtain paths to raw logs
val eventPaths = spark.table(s"${OVERWATCHETLDB}.spark_events_processedFiles")
  .select('filename, 'fileCreateEpochMS, 'fileCreateDate, 'fileSize)
  .filter('organization_id.isin(ORGIDS: _*)) // promotes data access - check access to files across workspaces??
  .filter('fileCreateDate.between(FROMDATE, UNTILDATE)) // partition col to limit data
  .distinct

val pathsGlob = eventPaths
  .orderBy('fileSize) // ensures the smallest files loaded first (for autoscaling)
  .select('filename)
  .as[String]
  .repartition(Math.max(REPARTITION_FACTOR, 240)) // (filecount / CORECOUNT) would be ideal if you have already determined number of files
  .filter(fn => pathExistsPar(fn, hadoopConf))
  .distinct
  .collect

// needed to do it this way avoid serialization issues
val pathsToLoadDF = sc.parallelize(pathsGlob.toSeq).toDF("filename")

if(pathsToLoadDF.isEmpty){
  print("Dataframe is empty, thus existing the job due to missing data")
  dbutils.notebook.exit("success")
}

// omit files that were partially read on Overwatch first ingest
val latestFileW = Window.partitionBy('filename).orderBy('fileCreateEpochMS.desc)

val pathsLoadedDetails = spark.table(s"${OVERWATCHETLDB}.spark_events_processedFiles")
  .select('filename, 'fileCreateEpochMS, 'fileCreateDate, 'fileSize, 'organization_id)
  .join(pathsToLoadDF, Seq("filename"))
  .withColumn("rnk", rank().over(latestFileW))
  .withColumn("rn", row_number().over(latestFileW))
  .filter('rnk === 1 && 'rn === 1).drop("rnk", "rn")

// drop details column if not needed to save space
val dropCols = Array("Classpath Entries", "System Properties", "Spark Properties", "System Properties", "HadoopProperties", "Hadoop Properties", "SparkContext Id", "Stage Infos")

val rawEventsDF = spark.read
  .option("badRecordsPath", "/tmp/hecksher/overwatch/tmpBadRecPath")
  .json(pathsGlob: _*)
  .drop(dropCols: _*)
  .filter('Event.isin("org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart", "org.apache.spark.sql.execution.ui.SparkListenerDriverAccumUpdates", "org.apache.spark.sql.execution.ui.SparkListenerJobStart"))

def scrubRawEvents(baseEventsDF: DataFrame): DataFrame = {
  val progressCol = if (baseEventsDF.schema.fields.map(_.name.toLowerCase).contains("progress")) {
    to_json(col("progress")).alias("progress")
  } else {
    lit(null).cast("string").alias("progress")
  }

  val stageIDColumnOverride: Column = if (baseEventsDF.columns.contains("stageId")) {
    when('Event === "org.apache.spark.scheduler.SparkListenerSpeculativeTaskSubmitted", col("stageId"))
      .otherwise(col("Stage ID"))
  } else col("Stage ID")

  val stageAttemptIDColumnOverride: Column = if (baseEventsDF.columns.contains("stageAttemptId")) {
    when('Event === "org.apache.spark.scheduler.SparkListenerSpeculativeTaskSubmitted", col("stageAttemptId"))
      .otherwise(col("Stage Attempt ID"))
  } else col("Stage Attempt ID")

  val eventsDF = if (baseEventsDF.columns.count(_.toLowerCase().replace(" ", "") == "stageid") > 1) {
    baseEventsDF
      .withColumn("progress", progressCol)
      .withColumn("filename", input_file_name)
      .withColumn("pathSize", size(split('filename, "/")))
      .withColumn("SparkContextId", split('filename, "/")('pathSize - lit(2)))
      .withColumn("clusterId", split('filename, "/")('pathSize - lit(5)))
      .withColumn("StageID", stageIDColumnOverride)
      .withColumn("StageAttemptID", stageAttemptIDColumnOverride)
      .drop("pathSize", "Stage ID", "stageId", "Stage Attempt ID", "stageAttemptId")
      .scrubSchema
  } else {
    baseEventsDF
      .withColumn("progress", progressCol)
      .withColumn("filename", input_file_name)
      .withColumn("pathSize", size(split('filename, "/")))
      .withColumn("SparkContextId", split('filename, "/")('pathSize - lit(2)))
      .withColumn("clusterId", split('filename, "/")('pathSize - lit(5)))
      .drop("pathSize")
      .scrubSchema
  }

  eventsDF.join(pathsLoadedDetails, Seq("filename"))
}

val scrubRawEventsDF = scrubRawEvents(rawEventsDF)

val columnNames = Seq("organization_id", "Event", "clusterId", "SparkContextId", "ExecutorID", "executionId", "description", "sparkPlanInfo", "details", "physicalPlanDescription", "accumUpdates", "filename", "fileCreateEpochMS", "fileCreateDate", "fileSize")
if(!(checkColumnsExist(scrubRawEventsDF, columnNames))){
  println("Required columns don't exist in the rawEventsDF Data Frame, thus existing the job due to missing data")
  dbutils.notebook.exit("success")
}

// WRITE THIS OUT TO RAWDF
val rawDagEvents = scrubRawEventsDF.select('organization_id, 'Event, 'clusterId, 'SparkContextId, 'ExecutorID, 'executionId, 'description, 'sparkPlanInfo, 'details, 'physicalPlanDescription, 'accumUpdates, 'filename, 'fileCreateEpochMS, 'fileCreateDate, 'fileSize)

// COMMAND ----------

// DBTITLE 1,Convert DAG data to something more friendly
case class NodeDetail(metricAlias: String, metricName: String)
val nodeDetails: Array[NodeDetail] = Array(
  NodeDetail("nodeName", "nodeName"),
  NodeDetail("rowCount", "estRowcount"),
  NodeDetail("partitionFilter", "mPartitionFilters"),
  NodeDetail("pushedFilter", "mPushedFilters"),
  NodeDetail("dataFilters", "mDataFilters"),
  NodeDetail("format", "mFormat"),
  NodeDetail("batch", "mBatched"),
  NodeDetail("location", "mLocation"),
  NodeDetail("readSchema", "mReadSchema")
)

def getTS(tsCol: Column): Column = from_unixtime(tsCol.cast("double") / lit(1000)).cast("timestamp")

def withSimplifiedDetails(dagColumnName: String, outputColumnName: String, nodeMetrics: Array[NodeDetail], df: DataFrame): DataFrame = {
    val sb = new StringBuilder
    sb.append(s"""transform(${dagColumnName}, c -> map("depth", c.depth""")
    nodeMetrics.map(nodeMetric => {
      sb.append(s""", "${nodeMetric.metricAlias}", c.${nodeMetric.metricName}""")
    })
  sb.append("))")
  df.withColumn("nodeMeta", expr(sb.toString).alias("dagDetailMap"))
    .withColumn("nodeMetrics", expr(s"""transform(${dagColumnName}, c -> transform(c.metrics, m -> map("accumulatorId", m.accumulatorId, "name", m.name, "type", m.metricType)))"""))
    .withColumn(outputColumnName, arrays_zip('nodeMeta, 'nodeMetrics))
    .drop("nodeMeta", "nodeMetrics")
}

def nodeMetaToStruct(mapColumnName: Column, outputColumnName: String, nodeMetrics: Array[NodeDetail], df: DataFrame): DataFrame = {
  val structCols = nodeMetrics.map(nodeMetric => {
    element_at(mapColumnName, nodeMetric.metricAlias).alias(nodeMetric.metricAlias)
  })
  df.withColumn(outputColumnName, struct(structCols: _*))
}

// This has the data you want/need. Depending ont he angle through which the dag is to be explored, it often helps to pre-agg and persist since this data can be quite large.
//.filter('Event.isin("org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart"))
val sparkEventsWDAG = rawDagEvents  
  .withColumn("improvedSparkDAG", when(col("sparkPlanInfo.children").isNotNull, parseChildrenUDF(col("sparkPlanInfo.children"))).otherwise(lit(null)))
  .drop("sparkPlanInfo")
  .filter('Event.isin("org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart", "org.apache.spark.sql.execution.ui.SparkListenerJobStart"))
  .select('organization_id, 'Event, 'clusterId, 'SparkContextId, 'executionId, 'description,
          'improvedSparkDAG, 'details, 'physicalPlanDescription, 'filename, 'fileCreateEpochMS, 'fileCreateDate, 'fileSize)

// Transform sparkEventsWDAG to be at an execution id level
val sparkDagByExecutionID = sparkEventsWDAG
  .transform(withSimplifiedDetails("improvedSparkDAG", "dagByNode", nodeDetails, _))

// Accumulator Data - provide easy access to all accumulator values by ID as a lookup for efficiency with the DAG Node Accumulator detailed metrics
//spark.conf.set("spark.sql.mapKeyDedupPolicy", "LAST_WIN") // Review this to ensure this gets the latest value by timestamp or if they are just dups
//val accumulatorValues = rawDagEvents
//  .filter('Event.isin("org.apache.spark.sql.execution.ui.SparkListenerDriverAccumUpdates"))
//  .select('clusterId.alias("cluster_id"), 'SparkContextId.alias("spark_context_id"), 'executionId.alias("execution_id"), 'accumUpdates, 'fileCreateEpochMS, 'fileCreateDate, 'fileSize)
//  .withColumn("accKVs", map_from_arrays(transform('accumUpdates, k => k(0)), transform('accumUpdates, k => k(1))))
//  .groupBy("cluster_id", "spark_context_id", "execution_id", "fileCreateDate")
//  .agg(
//      map_filter(aggregate(collect_list('accKVs), map(lit(-9989L),lit(0L)), (acc, m) => map_concat(acc, m)), (k,v) => k =!= lit(-9989L)).alias("accumKVs")
//  )

// Transform sparkDagByExecutionID to be at the node level
val sparkDagByExecutionNode = sparkDagByExecutionID
   .select('organization_id,
           'clusterId,
           'SparkContextId,
           'executionId,
           explode('dagByNode).alias("detailsByNode"),
           //'accumulator_values,
           'description,
           'details,
           'physicalPlanDescription,
           'fileCreateEpochMS,
           'filename,
           'fileSize)
   .transform(nodeMetaToStruct($"detailsByNode.nodeMeta", "nodeMetaStruct", nodeDetails, _))

// Creating a temp view so we can use sql to easily join it with existing gold tables
// Store this somewhere if you think you will reuse the data as is.
// display(sparkDagByExecutionNode)
sparkDagByExecutionNode.createOrReplaceTempView("sparkDagByExecutionNode")

// COMMAND ----------

// MAGIC %python
// MAGIC # to delete 
// MAGIC spark.table("sparkDagByExecutionNode").printSchema

// COMMAND ----------

// DBTITLE 1, Event Logs above 1GB
// MAGIC %sql
// MAGIC select * from ${overwatchDbName}.spark_events_processedfiles
// MAGIC where fileSize >= 1000000000
// MAGIC and organization_id = ${orgId}
// MAGIC and fileCreateDate = CAST(getArgument("fromDate") AS DATE);

// COMMAND ----------

// DBTITLE 1, Delete Old JSONs from DBFS
// MAGIC %python
// MAGIC
// MAGIC from datetime import datetime, timedelta, date
// MAGIC
// MAGIC today = datetime.now().date()
// MAGIC files = dbutils.fs.ls('dbfs:/cdp-platform-manager/tmp')
// MAGIC count = 0
// MAGIC for file in files:
// MAGIC     if "overwatch" in file.name:
// MAGIC         try:
// MAGIC             # Extract the date from the file assuming the date is in YYYY-MM-DD format
// MAGIC             file_date = file.name.split('.')[0][-10:]
// MAGIC             file_date = datetime.strptime(file_date, '%Y-%m-%d').date()
// MAGIC
// MAGIC             days_difference = (today - file_date).days
// MAGIC             if days_difference > 90:
// MAGIC                 dbutils.fs.rm(file.path)
// MAGIC                 count += 1
// MAGIC
// MAGIC         except Exception as exc:
// MAGIC             print(f'Error while trying to delete {file} - {exc}')
// MAGIC
// MAGIC print(f'Deleted {count} JSONs')

// COMMAND ----------

// DBTITLE 1,Refactor
// MAGIC %python
// MAGIC
// MAGIC db = dbutils.widgets.get('overwatchDbName')
// MAGIC FROMDATE = dbutils.widgets.get('fromDate')
// MAGIC UNTILDATE = dbutils.widgets.get('untilDate')
// MAGIC orgId = dbutils.widgets.get('orgId')
// MAGIC
// MAGIC query = spark.sql(f"""
// MAGIC   WITH spark_job AS (
// MAGIC     SELECT
// MAGIC       sj.organization_id,
// MAGIC       sj.cluster_id,
// MAGIC       sj.user_email,
// MAGIC       CASE
// MAGIC         WHEN sj.user_email NOT LIKE '%redacted%' THEN sj.user_email
// MAGIC       END as cleaned_user_email,
// MAGIC       sj.db_job_id,
// MAGIC       sj.spark_context_id,
// MAGIC       sj.execution_id,
// MAGIC       jr.request_detail.submissionRequest.submitSourceIP,
// MAGIC       jr.request_detail.submissionRequest.submitUserAgent,
// MAGIC       MIN(
// MAGIC         from_unixtime(CAST(unixTimeMS / 1000 AS BIGINT), 'yyyy-MM-dd')
// MAGIC       ) OVER (
// MAGIC         PARTITION BY sj.organization_id,
// MAGIC         sj.cluster_id,
// MAGIC         sj.spark_context_id
// MAGIC       ) AS date
// MAGIC     FROM
// MAGIC       overwatch.sparkjob sj
// MAGIC       LEFT JOIN overwatch.jobrun jr ON sj.organization_id = jr.organization_id
// MAGIC       AND sj.db_job_id = jr.job_id
// MAGIC       AND sj.cluster_id = jr.cluster_id
// MAGIC   ),
// MAGIC   usage_type AS (
// MAGIC     SELECT
// MAGIC       *,
// MAGIC       CASE
// MAGIC         WHEN (
// MAGIC           description LIKE '%INSERT%'
// MAGIC           OR description LIKE '%WRITE%'
// MAGIC           OR description LIKE '%CREATE%'
// MAGIC           OR description LIKE '%DELETE%'
// MAGIC           OR description LIKE '%UPDATE%'
// MAGIC           OR description LIKE '%SAVE%'
// MAGIC         ) THEN 'write'
// MAGIC         ELSE 'read'
// MAGIC       END AS usage_type
// MAGIC     FROM
// MAGIC       sparkDagByExecutionNode
// MAGIC   )
// MAGIC   SELECT
// MAGIC     sj.organization_id,
// MAGIC     'cluster' AS usage_source,
// MAGIC     ut.usage_type,
// MAGIC     sj.cluster_id,
// MAGIC     COALESCE(sj.cleaned_user_email, sj.user_email) AS user_email,
// MAGIC     sj.db_job_id,
// MAGIC     sj.spark_context_id,
// MAGIC     sj.execution_id,
// MAGIC     sj.date,
// MAGIC     ut.nodeMetaStruct ['location'] AS data_location,
// MAGIC     sj.submitSourceIP,
// MAGIC     sj.submitUserAgent
// MAGIC   FROM
// MAGIC     spark_job sj
// MAGIC     INNER JOIN usage_type ut ON sj.organization_id = ut.organization_id
// MAGIC     AND sj.cluster_id = ut.clusterId
// MAGIC     AND sj.spark_context_id = ut.SparkContextId
// MAGIC     AND sj.execution_id = ut.executionId
// MAGIC   WHERE
// MAGIC     ut.nodeMetaStruct ['location'] NOT IN ('null', '')                 
// MAGIC """)
// MAGIC
// MAGIC # Determine if the sqlqueryhistory table exists
// MAGIC try:
// MAGIC   exists = spark.sql("SHOW TABLES IN `{db}` like '{tbl}'".format(db='overwatch', tbl='sqlqueryhistory')).count() == 1
// MAGIC except Exception as error:
// MAGIC   exists = False
// MAGIC
// MAGIC # UNION the sqlqueryhistory table if exists
// MAGIC if not exists:
// MAGIC   print("No sqlqueryhistory Table")
// MAGIC if exists:
// MAGIC
// MAGIC   sql_query = spark.sql(f"""
// MAGIC     SELECT
// MAGIC       'sqlEndpoint' AS usage_source,
// MAGIC     CASE
// MAGIC         WHEN read_bytes + read_cache_bytes + read_remote_bytes > 0 THEN 'read'
// MAGIC         ELSE 'write'
// MAGIC       END AS usage_type,
// MAGIC       organization_id,
// MAGIC       warehouse_id AS cluster_id,
// MAGIC       user_name AS user_email,
// MAGIC       -1 AS db_job_id,
// MAGIC       -1 AS spark_context_id,
// MAGIC       query_id AS execution_id,
// MAGIC       FROM_UNIXTIME(query_start_time_ms / 1000) AS date,
// MAGIC       query_text AS data_location,
// MAGIC       '-1' AS submitSourceIP,
// MAGIC       '-1' AS submitUserAgent
// MAGIC     FROM
// MAGIC       overwatch.sqlqueryhistory
// MAGIC     WHERE
// MAGIC       CAST(
// MAGIC         FROM_UNIXTIME(query_start_time_ms / 1000) AS DATE
// MAGIC       ) BETWEEN '{FROMDATE}'
// MAGIC       AND '{UNTILDATE}'
// MAGIC       AND status = 'FINISHED'
// MAGIC       AND (
// MAGIC         read_bytes + read_cache_bytes + read_remote_bytes > 0
// MAGIC         OR write_remote_bytes > 0
// MAGIC       )
// MAGIC       AND organization_id = '{orgId}'                   
// MAGIC   """)
// MAGIC   query = sql_query.union(query)
// MAGIC
// MAGIC query.write.mode("overwrite").format("delta").save("dbfs:/FileStore/GCP_Migration_Info/OverwatchLineageNew")
// MAGIC
// MAGIC #resjson = df.toPandas().to_json(orient='records', force_ascii=False)
// MAGIC #try:
// MAGIC #   dbutils.fs.rm('dbfs:/cdp-platform-manager/tmp/overwatch--{dt}.json'.format(dt=FROMDATE))
// MAGIC #except:
// MAGIC #   one = 1
// MAGIC #dbutils.fs.put('dbfs:/cdp-platform-manager/tmp/overwatch--{dt}.json'.format(dt=FROMDATE), resjson)
// MAGIC #df.toPandas().to_json('/dbfs/cdp-platform-manager/tmp/overwatch--{dt}.json'.format(dt=FROMDATE), orient='records', force_ascii=False)
// MAGIC #dbutils.notebook.exit(json.dumps({'file_location': 'dbfs:/cdp-platform-manager/tmp/overwatch--{dt}.json'.format(dt=FROMDATE)}))

// COMMAND ----------

// DBTITLE 1,Original
// MAGIC %python
// MAGIC
// MAGIC db = dbutils.widgets.get('overwatchDbName')
// MAGIC FROMDATE = dbutils.widgets.get('fromDate')
// MAGIC UNTILDATE = dbutils.widgets.get('untilDate')
// MAGIC orgId = dbutils.widgets.get('orgId')
// MAGIC
// MAGIC try:
// MAGIC   exists = True if spark.sql("SHOW TABLES IN `{db}` like '{tbl}'".format(db='overwatch', tbl='sqlqueryhistory')).count() == 1 else False
// MAGIC except Exception as error:
// MAGIC   exists = False
// MAGIC
// MAGIC if exists == False:
// MAGIC   print("No sqlqueryhistory Table")
// MAGIC
// MAGIC   df = spark.sql(f"""
// MAGIC                Select sparkjob.organization_id,
// MAGIC                       'notebook' as usage_source,
// MAGIC                       case when dag.description like '%INSERT%' then 'write'
// MAGIC                             when dag.description like '%WRITE%' then 'write'
// MAGIC                             when dag.description like '%CREATE%' then 'write'
// MAGIC                             when dag.description like '%DELETE%' then 'write'
// MAGIC                             when dag.description like '%UPDATE%' then 'write'
// MAGIC                             when dag.description like '%SAVE%' then 'write'
// MAGIC                             else 'read' end as usage_type,
// MAGIC                       'null' as usage_type,
// MAGIC                       sparkjob.cluster_id,
// MAGIC                       Case when sparkjob.user_email like '%redacted%' then sparkjob2.user_email else sparkjob.user_email end as user_email,
// MAGIC                       sparkjob.db_job_id,
// MAGIC                       sparkjob.spark_context_id,
// MAGIC                       sparkjob.execution_id,
// MAGIC                       sparkjob.date,
// MAGIC                       dag.nodeMetaStruct['location'] as data_location,
// MAGIC                       sparkjob.submitSourceIP,
// MAGIC                       sparkjob.submitUserAgent
// MAGIC                FROM(
// MAGIC                  Select sj.organization_id,
// MAGIC                         sj.cluster_id,
// MAGIC                         sj.user_email,
// MAGIC                         sj.db_job_id,
// MAGIC                         spark_context_id,
// MAGIC                         execution_id,
// MAGIC                         jr.request_detail.submissionRequest.submitSourceIP,
// MAGIC                         jr.request_detail.submissionRequest.submitUserAgent,
// MAGIC                         from_unixtime(cast(min(unixTimeMS)/1000 as bigint),'yyyy-MM-dd') as date
// MAGIC                   FROM overwatch.sparkjob sj 
// MAGIC                   LEFT JOIN overwatch.jobrun jr
// MAGIC                     on sj.organization_id = jr.organization_id
// MAGIC                     and sj.db_job_id = jr.job_id
// MAGIC                     and sj.cluster_id = jr.cluster_id
// MAGIC                   Group by sj.organization_id,
// MAGIC                           sj.cluster_id,
// MAGIC                           user_email,
// MAGIC                           db_job_id,
// MAGIC                           spark_context_id,
// MAGIC                           execution_id,
// MAGIC                           jr.request_detail.submissionRequest.submitSourceIP,
// MAGIC                           jr.request_detail.submissionRequest.submitUserAgent
// MAGIC                     ) sparkjob
// MAGIC                LEFT JOIN (
// MAGIC                  Select organization_id,
// MAGIC                         cluster_id,
// MAGIC                         spark_context_id,
// MAGIC                         max(user_email) as user_email
// MAGIC                  FROM overwatch.sparkjob
// MAGIC                  Where user_email not like '%redacted%'
// MAGIC                  Group by organization_id,
// MAGIC                           cluster_id,
// MAGIC                           spark_context_id
// MAGIC                     ) sparkjob2
// MAGIC                  on sparkjob.organization_id = sparkjob2.organization_id
// MAGIC                  and sparkjob.cluster_id = sparkjob2.cluster_id
// MAGIC                  and sparkjob.spark_context_id = sparkjob2.spark_context_id
// MAGIC                INNER JOIN sparkDagByExecutionNode dag
// MAGIC                  on  sparkjob.organization_id = dag.organization_id
// MAGIC                  and sparkjob.cluster_id = dag.clusterId
// MAGIC                  and sparkjob.spark_context_id = dag.SparkContextId
// MAGIC                  and sparkjob.execution_id = dag.executionId
// MAGIC                Where dag.nodeMetaStruct['location'] != 'null' and dag.nodeMetaStruct['location'] != ''
// MAGIC                """)
// MAGIC
// MAGIC else:
// MAGIC   df = spark.sql(f"""
// MAGIC                /*Select 'sqlEndpoint' as usage_source,
// MAGIC                         Case when (read_bytes + read_cache_bytes + read_remote_bytes) > 0 then 'read'
// MAGIC                              else 'write' end as usage_type,
// MAGIC                         organization_id,
// MAGIC                         warehouse_id as cluster_id,
// MAGIC                         user_name as user_email,
// MAGIC                         0 as db_job_id,
// MAGIC                         0 as spark_context_id,
// MAGIC                         query_id as execution_id,
// MAGIC                         from_unixtime(query_start_time_ms/1000) as date,
// MAGIC                         query_text as data_location,
// MAGIC                         '' as submitSourceIP,
// MAGIC                         '' as submitUserAgent
// MAGIC                FROM overwatch.sqlqueryhistory sql
// MAGIC                Where Cast(from_unixtime(query_start_time_ms/1000) as date) between '{FROMDATE}' and '{UNTILDATE}'
// MAGIC                       and status ='FINISHED'
// MAGIC                       and ((read_bytes + read_cache_bytes + read_remote_bytes) > 0
// MAGIC                            or write_remote_bytes > 0)
// MAGIC                       and organization_id = '{orgId}'
// MAGIC                UNION*/
// MAGIC                Select sparkjob.organization_id,
// MAGIC                       'notebook' as usage_source,
// MAGIC                       /*case when dag.description like '%INSERT%' then 'write'
// MAGIC                             when dag.description like '%WRITE%' then 'write'
// MAGIC                             when dag.description like '%CREATE%' then 'write'
// MAGIC                             when dag.description like '%DELETE%' then 'write'
// MAGIC                             when dag.description like '%UPDATE%' then 'write'
// MAGIC                             when dag.description like '%SAVE%' then 'write'
// MAGIC                             else 'read' end as usage_type,
// MAGIC                       sparkjob.cluster_id,*/
// MAGIC                       Case when sparkjob.user_email like '%redacted%' then sparkjob2.user_email else sparkjob.user_email end as user_email,
// MAGIC                       sparkjob.db_job_id,
// MAGIC                       sparkjob.spark_context_id,
// MAGIC                       sparkjob.execution_id,
// MAGIC                       sparkjob.date,
// MAGIC                       dag.nodeMetaStruct['location'] as data_location,
// MAGIC                       sparkjob.submitSourceIP,
// MAGIC                       sparkjob.submitUserAgent
// MAGIC                FROM(
// MAGIC                  Select sj.organization_id,
// MAGIC                         sj.cluster_id,
// MAGIC                         sj.user_email,
// MAGIC                         sj.db_job_id,
// MAGIC                         spark_context_id,
// MAGIC                         execution_id,
// MAGIC                         jr.request_detail.submissionRequest.submitSourceIP,
// MAGIC                         jr.request_detail.submissionRequest.submitUserAgent,
// MAGIC                         from_unixtime(cast(min(unixTimeMS)/1000 as bigint),'yyyy-MM-dd') as date
// MAGIC                   FROM overwatch.sparkjob sj 
// MAGIC                    LEFT JOIN overwatch.jobrun jr
// MAGIC                     on sj.organization_id = jr.organization_id
// MAGIC                     and sj.db_job_id = jr.job_id
// MAGIC                     and sj.cluster_id = jr.cluster_id
// MAGIC                   Group by sj.organization_id,
// MAGIC                           sj.cluster_id,
// MAGIC                           user_email,
// MAGIC                           db_job_id,
// MAGIC                           spark_context_id,
// MAGIC                           execution_id,
// MAGIC                           jr.request_detail.submissionRequest.submitSourceIP,
// MAGIC                           jr.request_detail.submissionRequest.submitUserAgent
// MAGIC                     ) sparkjob
// MAGIC                LEFT JOIN (
// MAGIC                  Select organization_id,
// MAGIC                         cluster_id,
// MAGIC                         spark_context_id,
// MAGIC                         max(user_email) as user_email
// MAGIC                  FROM overwatch.sparkjob
// MAGIC                  Where user_email not like '%redacted%'
// MAGIC                  Group by organization_id,
// MAGIC                           cluster_id,
// MAGIC                           spark_context_id
// MAGIC                     ) sparkjob2
// MAGIC                  on sparkjob.organization_id = sparkjob2.organization_id
// MAGIC                  and sparkjob.cluster_id = sparkjob2.cluster_id
// MAGIC                  and sparkjob.spark_context_id = sparkjob2.spark_context_id
// MAGIC                INNER JOIN sparkDagByExecutionNode dag
// MAGIC                  on  sparkjob.organization_id = dag.organization_id
// MAGIC                  and sparkjob.cluster_id = dag.clusterId
// MAGIC                  and sparkjob.spark_context_id = dag.SparkContextId
// MAGIC                  and sparkjob.execution_id = dag.executionId
// MAGIC                Where dag.nodeMetaStruct['location'] != 'null' and dag.nodeMetaStruct['location'] != ''
// MAGIC
// MAGIC                """)
// MAGIC
// MAGIC df.write.mode("overwrite").format("delta").save("dbfs:/FileStore/GCP_Migration_Info/OverwatchLineageOld")

// COMMAND ----------

// MAGIC %md TODO
// MAGIC * Parse the data location column
// MAGIC * Apply the date filter? Maybe we can just SCD type 1

// COMMAND ----------

// MAGIC %python
// MAGIC files = spark.read.table("overwatch_etl.spark_events_processedFiles").limit(10).toPandas()

// COMMAND ----------

// MAGIC %python
// MAGIC dbutils.fs.ls('dbfs:/mnt/cluster-logs/prod-sadmecom-secure/0608-223431-z0a5t2w9/eventlog/0608-223431-z0a5t2w9_172_17_100_7/1858417890263885133/eventlog-2023-06-28--11-45.gz')

// COMMAND ----------

// MAGIC %python
// MAGIC import pyspark.sql.functions as F
// MAGIC log = spark.read.option("sep", "\t").csv("dbfs:/mnt/cluster-logs/prod-sadmecom-secure/0608-223431-z0a5t2w9/eventlog/0608-223431-z0a5t2w9_172_17_100_7/1858417890263885133/eventlog-2023-06-28--11-45.gz")
// MAGIC log.withColumn(F.from_json('_c0')).display()
