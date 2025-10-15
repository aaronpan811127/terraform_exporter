// Databricks notebook source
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
import org.apache.spark.util.SerializableConfiguration
import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.sql.expressions.Window
import java.time.LocalDate
import java.time.format.DateTimeFormatter

// COMMAND ----------

spark.conf.set("spark.sql.caseSensitive", "true")
//spark.conf.set("spark.driver.maxResultSize", 0) -- this config is in cluster config
spark.conf.set("spark.sql.files.maxPartitionBytes", 1024*1024*16) // perf -- reduce work per worker -- major explosion
spark.conf.set("spark.databricks.delta.properties.defaults.autoOptimize.optimizeWrite", true) // allows us to skip the intermediate persist

// COMMAND ----------

dbutils.widgets.removeAll()
dbutils.widgets.text("dagInformationTable", "dag_information")
dbutils.widgets.text("dagInformationLocation", "")
dbutils.widgets.text("overwatchDbName", "")
dbutils.widgets.text("maxNodeDepth", "200")
dbutils.widgets.text("fromDate", "")
dbutils.widgets.dropdown("maxDaysToProcess", "7", Seq("1", "2", "3", "4", "5", "6", "7", "8", "9", "10"))

// COMMAND ----------

val OVERWATCHETLDB = dbutils.widgets.get("overwatchDbName")
val DAG_INFORMATION_TABLE = dbutils.widgets.get("dagInformationTable")
val DAG_INFORMATION_LOCATION = dbutils.widgets.get("dagInformationLocation") + "/" + DAG_INFORMATION_TABLE
val FROMDATE = dbutils.widgets.get("fromDate") 
val MAXDAYSTOPROCESS = dbutils.widgets.get("maxDaysToProcess").toInt 

private def getCoresPerWorker: Int = sc.parallelize("1", 1)
  .map(_ => java.lang.Runtime.getRuntime.availableProcessors).collect()(0)

private def getNumberOfWorkerNodes: Int = sc.statusTracker.getExecutorInfos.length - 1

val CORECOUNT = getCoresPerWorker * getNumberOfWorkerNodes
val REPARTITION_FACTOR = CORECOUNT * 6
val MAXNODEDEPTH = dbutils.widgets.get("maxNodeDepth").toInt // how deep into the plan to go before breaking out. Used to prevent JVM overflow on array size.

// COMMAND ----------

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
  dbutils.notebook.exit("success1")
}

var max_date = ""

if((spark.catalog.tableExists(s"${OVERWATCHETLDB}.${DAG_INFORMATION_TABLE}"))){

  val max = spark.sql(s"select CAST(max(fileCreateDate) AS String) from ${OVERWATCHETLDB}.${DAG_INFORMATION_TABLE}").collect()

  if(max.nonEmpty && max(0)(0) != null){
    max_date = max(0)(0).toString.replace('/', '-')
  }else{
    max_date = FROMDATE.toString
  }
  
}else{
  max_date = FROMDATE.toString
  spark.sql(s"""CREATE TABLE IF NOT EXISTS ${OVERWATCHETLDB}.${DAG_INFORMATION_TABLE} (
                                    organization_id string, 
                                    clusterId string, 
                                    SparkContextId string, 
                                    executionId bigint, 
                                    detailsByNode struct<nodeMeta:map<string,string>,nodeMetrics:array<map<string,string>>>, 
                                    description string, 
                                    details string,
                                    physicalPlanDescription string, 
                                    fileCreateEpochMS bigint, 
                                    filename string, 
                                    fileSize bigint, 
                                    fileCreateDate date,
                                    nodeMetaStruct struct<nodeName:string,rowCount:string,partitionFilter:string,pushedFilter:string,dataFilters:string,format:string,batch:string,location:string,readSchema:string>)
                                  USING delta
                                  PARTITIONED BY (fileCreateDate)
                                  LOCATION '${DAG_INFORMATION_LOCATION}'""")
}

val UNTILDATE = LocalDate.parse(max_date, DateTimeFormatter.ISO_LOCAL_DATE).plusDays(MAXDAYSTOPROCESS).format(DateTimeFormatter.ISO_LOCAL_DATE)
println(max_date)
println(UNTILDATE)

// read to obtain paths to raw logs
var eventPaths = spark.table(s"${OVERWATCHETLDB}.spark_events_processedFiles")
                      .select('filename, 'fileCreateEpochMS, 'fileCreateDate, 'fileSize)
                      .filter('fileCreateDate.between(max_date, UNTILDATE))
                      .distinct



// COMMAND ----------


val pathsGlob = (eventPaths.orderBy('fileSize) // ensures the smallest files loaded first (for autoscaling)
                           .select('filename)
                           .as[String]
                           .repartition(Math.max(REPARTITION_FACTOR, 240))
                           .filter(fn => pathExistsPar(fn, hadoopConf))
                           .distinct
                           .collect())

// needed to do it this way avoid serialization issues
val pathsToLoadDF = sc.parallelize(pathsGlob.toSeq).toDF("filename")

if(pathsToLoadDF.isEmpty){
  print("Dataframe is empty, thus existing the job due to missing data")
  dbutils.notebook.exit("success2")
}

// omit files that were partially read on Overwatch first ingest
val latestFileW = Window.partitionBy('filename).orderBy('fileCreateEpochMS.desc)

val pathsLoadedDetails = spark.table(s"${OVERWATCHETLDB}.spark_events_processedFiles")
  .select('filename, 'fileCreateEpochMS, 'fileCreateDate, 'fileSize, 'organization_id)
  .filter('fileCreateDate.between(max_date, UNTILDATE))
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

// COMMAND ----------

val columnNames = Seq("organization_id", "Event", "clusterId", "SparkContextId", "ExecutorID", "executionId", "description", "sparkPlanInfo", "details", "physicalPlanDescription", "accumUpdates", "filename", "fileCreateEpochMS", "fileCreateDate", "fileSize")

if(!(checkColumnsExist(scrubRawEventsDF, columnNames))){
  println("Required columns don't exist in the rawEventsDF Data Frame, thus existing the job due to missing data")
  dbutils.notebook.exit("success3")
}

// WRITE THIS OUT TO RAWDF
val rawDagEvents = scrubRawEventsDF.select('organization_id, 'Event, 'clusterId, 'SparkContextId, 'ExecutorID, 'executionId, 'description, 'sparkPlanInfo, 'details, 'physicalPlanDescription, 'accumUpdates, 'filename, 'fileCreateEpochMS, 'fileCreateDate, 'fileSize)

// COMMAND ----------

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
val sparkEventsWDAG = rawDagEvents  
  .withColumn("improvedSparkDAG", when(col("sparkPlanInfo.children").isNotNull, parseChildrenUDF(col("sparkPlanInfo.children"))).otherwise(lit(null)))
  .drop("sparkPlanInfo")
  .filter('Event.isin("org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart", "org.apache.spark.sql.execution.ui.SparkListenerJobStart"))
  .select('organization_id, 'Event, 'clusterId, 'SparkContextId, 'executionId, 'description,
          'improvedSparkDAG, 'details, 'physicalPlanDescription, 'filename, 'fileCreateEpochMS, 'fileCreateDate, 'fileSize)

// Transform sparkEventsWDAG to be at an execution id level
val sparkDagByExecutionID = sparkEventsWDAG
  .transform(withSimplifiedDetails("improvedSparkDAG", "dagByNode", nodeDetails, _))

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
           'fileCreateDate,
           'filename,
           'fileSize)
   .transform(nodeMetaToStruct($"detailsByNode.nodeMeta", "nodeMetaStruct", nodeDetails, _))

// Creating a temp view so we can use sql to easily join it with existing gold tables
sparkDagByExecutionNode.createOrReplaceTempView("sparkDagByExecutionNode")

//display(spark.table("sparkDagByExecutionNode"))

// Write the data
spark.sql(s"""MERGE INTO ${OVERWATCHETLDB}.${DAG_INFORMATION_TABLE} USING sparkDagByExecutionNode
               ON ${OVERWATCHETLDB}.${DAG_INFORMATION_TABLE}.organization_id = sparkDagByExecutionNode.organization_id
                  and ${OVERWATCHETLDB}.${DAG_INFORMATION_TABLE}.clusterId = sparkDagByExecutionNode.clusterId
                  and ${OVERWATCHETLDB}.${DAG_INFORMATION_TABLE}.SparkContextId = sparkDagByExecutionNode.SparkContextId
                  and ${OVERWATCHETLDB}.${DAG_INFORMATION_TABLE}.executionId = sparkDagByExecutionNode.executionId
                  and ${OVERWATCHETLDB}.${DAG_INFORMATION_TABLE}.fileCreateDate = sparkDagByExecutionNode.fileCreateDate
               WHEN NOT MATCHED THEN INSERT * """)
