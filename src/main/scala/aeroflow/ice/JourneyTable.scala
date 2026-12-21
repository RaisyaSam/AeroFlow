package aeroflow.ice

import java.nio.file.{Files,StandardOpenOption}
import java.nio.charset.StandardCharsets.UTF_8
import java.sql.Timestamp
import java.time.Instant
import java.util.UUID
import org.apache.iceberg.spark.Spark3Util
import org.apache.spark.sql.{DataFrame,SparkSession}
import org.apache.spark.sql.functions._

/** Single driver and catalog writer. Each table name scopes one generator population. */
final class JourneyTable(val spark: SparkSession, val name: String) {
  require(name.matches("[a-z][a-z0-9_]{0,79}"))
  val table = "af.aviation." + name
  private def sql(q: String) = spark.sql(q)
  private def iceberg = Spark3Util.loadIcebergTable(spark,table)
  def current: Long = Option(iceberg.currentSnapshot()).map(_.snapshotId()).getOrElse(0L)
  def rows = spark.table(table)
  def at(id: Long): DataFrame = {
    require(id>0)
    sql(s"SELECT * FROM $table VERSION AS OF $id")
  }
  def watermark = rows.agg(max("receivedUtc")).first().getAs[Timestamp](0)
  def files = sql(s"SELECT spec_id,file_path,record_count FROM $table.files")
  def snapshots = sql(s"SELECT committed_at,snapshot_id,parent_id,operation FROM $table.snapshots ORDER BY committed_at")
  private def audit(id: String, action: String, before: Long, after: Long): Unit = {
    val line = s"${Instant.now}\t$name\t$id\t$action\t$before\t$after\n"
    Files.write(Store.home.resolve("audit.tsv"),line.getBytes(UTF_8),StandardOpenOption.CREATE,StandardOpenOption.APPEND)
    println(line.trim)
  }

  def init(): Unit = {
    sql(s"""CREATE TABLE IF NOT EXISTS $table (
      eventId BIGINT, traveller STRING, occurrence STRING, seat INT, scheduledUtc TIMESTAMP,
      departed TIMESTAMP, boardedUtc TIMESTAMP, receivedUtc TIMESTAMP, late BOOLEAN,
      sourceVersion BIGINT, deliveryId STRING, ingestedUtc TIMESTAMP)
      USING iceberg PARTITIONED BY (days(scheduledUtc))
      TBLPROPERTIES ('format-version'='2','write.merge.mode'='copy-on-write')""")
  }

  def evolve(): Unit = {
    if (!rows.columns.contains("review"))
      sql(s"ALTER TABLE $table ADD COLUMNS (review STRING)")
    if (iceberg.spec().fields().get(0).transform().toString == "day")
      sql(s"ALTER TABLE $table REPLACE PARTITION FIELD days(scheduledUtc) WITH months(scheduledUtc)")
    require(iceberg.spec().fields().get(0).transform().toString == "month")
  }

  private val fields = Seq("eventId","traveller","occurrence","seat","scheduledUtc","departed",
    "boardedUtc","receivedUtc","late","sourceVersion")
  def merge(input: DataFrame, id: String, failBeforePublish: Boolean=false): Long = {
    require(id.matches("[A-Za-z0-9_-]{1,180}"))
    val before = current
    val business = fields ++ (if (rows.columns.contains("review")) Seq("review") else Nil)
    val source = if (business.contains("review") && !input.columns.contains("review"))
      input.withColumn("review",lit(null).cast("string")) else input
    val incoming = source.select(business.map(col):_*).distinct().cache()
    val branch = "stage" + UUID.randomUUID().toString.replace("-","")
    var staged = false
    try {
      val invalid = fields.map(f => col(f).isNull).reduce(_ || _) ||
        expr("sourceVersion < 1 OR seat < 1 OR boardedUtc >= departed OR receivedUtc < boardedUtc")
      require(incoming.where(invalid).take(1).isEmpty,"Invalid incoming event")
      require(incoming.groupBy("eventId").count().where("count>1").take(1).isEmpty,"Conflicting event in input")
      val target = rows.select(business.map(col):_*).as("t")
      val joined = incoming.as("s").join(target,Seq("eventId"),"left")
      val differs = business.filterNot(_=="eventId").map(f => !(col("s."+f) <=> col("t."+f))).reduce(_ || _)
      require(joined.filter(expr("s.sourceVersion = t.sourceVersion") && differs).take(1).isEmpty,
        "Conflicting payload for an existing version")
      val delta = joined.where("t.sourceVersion IS NULL OR s.sourceVersion > t.sourceVersion")
        .select(business.map(f => col("s."+f)):_*)
        .withColumn("deliveryId",lit(id)).withColumn("ingestedUtc",lit(Timestamp.from(Instant.now)))
        .select(rows.columns.map(col):_*)
      if (delta.take(1).isEmpty) {
        audit(id,"NO_CHANGE",before,before)
        before
      } else if (before == 0L) {
        require(!failBeforePublish,"Injected failure before initial append")
        delta.writeTo(table).append()
        val after = current
        audit(id,"INITIAL",before,after)
        after
      } else {
        iceberg.manageSnapshots().createBranch(branch,before).commit()
        staged = true
        delta.createOrReplaceTempView("incoming_"+branch)
        sql(s"""MERGE INTO $table.branch_$branch t USING incoming_$branch s ON t.eventId = s.eventId
          WHEN MATCHED AND s.sourceVersion > t.sourceVersion THEN UPDATE SET *
          WHEN NOT MATCHED THEN INSERT *""")
        val candidate = iceberg.refs().get(branch).snapshotId()
        require(candidate != before, "Missing staged commit")
        val changes = at(candidate).select(business.map(col):_*)
        require(delta.select(business.map(col):_*).exceptAll(changes).take(1).isEmpty,"Staged records missing")
        require(!failBeforePublish,"Injected failure after staging")
        require(current == before,"Main changed during validation")
        iceberg.manageSnapshots().fastForwardBranch("main",branch).commit()
        audit(id,"MERGE",before,candidate)
        candidate
      }
    } catch {
      case ex: Exception =>
        audit(id,"FAILED",before,current)
        throw ex
    } finally {
      incoming.unpersist()
      if (staged) {
        spark.catalog.dropTempView("incoming_"+branch)
        iceberg.manageSnapshots().removeBranch(branch).commit()
      }
    }
  }

  def rollback(id: Long): Unit = {
    val before = current
    require(id>0 && before!=id)
    iceberg.manageSnapshots().rollbackTo(id).commit()
    require(current==id)
    audit("operator","ROLLBACK",before,id)
  }
}
