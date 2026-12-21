package aeroflow.lake

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, StandardCopyOption}
import java.security.MessageDigest
import java.time.Instant
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.StructType
import scala.collection.JavaConverters._

object Contracts {
  private val schedule = "occurrence STRING, carrier STRING, service STRING, origin STRING, destination STRING, scheduledUtc TIMESTAMP, plannedArrival TIMESTAMP, aircraft STRING"
  val schemas = Map(
    "airports" -> "code STRING, city STRING, country STRING, zone STRING",
    "aircraft" -> "aircraft STRING, seats INT",
    "airlines" -> "carrier STRING",
    "passenger_profiles" -> "traveller STRING, tier STRING",
    "flight_schedules" -> schedule,
    "flight_occurrences" -> (schedule + ", status STRING, revision BIGINT, departed TIMESTAMP, arrived TIMESTAMP, delayMinutes INT, load INT"),
    "bookings" -> "booking STRING, traveller STRING, occurrence STRING, seat INT, bookedUtc TIMESTAMP",
    "passenger_flight_events" -> ("eventId BIGINT, booking STRING, traveller STRING, occurrence STRING, seat INT, " +
      "carrier STRING, service STRING, origin STRING, destination STRING, scheduledUtc TIMESTAMP, departed TIMESTAMP, connecting BOOLEAN, boardedUtc TIMESTAMP, receivedUtc TIMESTAMP"),
    "flight_delays" -> "occurrence STRING, delayMinutes INT, reason STRING",
    "cancellations" -> "occurrence STRING, cancelledUtc TIMESTAMP, reason STRING",
    "operational_events" -> "occurrence STRING, kind STRING, eventUtc TIMESTAMP"
  ).map { case (k,v) => k -> StructType.fromDDL(v) }

  def check(name: String, schema: StructType): Unit = {
    def shape(s: StructType) = s.fields.map(f => f.name -> f.dataType).toList.sortBy(_._1)
    require(shape(schema)==shape(schemas(name)), s"Schema drift in $name: ${schema.simpleString}")
  }
}

case class Batch(path: Path, id: String, delivery: String, ingested: String, rows: Map[String,Long])

object Bronze {
  private def digest(d: MessageDigest) = d.digest().map(b => f"$b%02x").mkString
  def checksum(file: Path): String = {
    val stream = Files.newInputStream(file)
    val hash = MessageDigest.getInstance("SHA-256")
    val buf = new Array[Byte](65536)
    try {
      var n = stream.read(buf)
      while (n >= 0) { hash.update(buf,0,n); n = stream.read(buf) }
      digest(hash)
    } finally stream.close()
  }
  private def parts(dir: Path) = {
    require(Files.isDirectory(dir), s"Missing source directory $dir")
    val files = Files.list(dir)
    try files.iterator.asScala.filter(_.toString.endsWith(".parquet")).toVector.sortBy(_.toString)
    finally files.close()
  }
  def put(file: Path, value: String): Unit = Files.write(file,value.getBytes(UTF_8))
  def text(file: Path): String = new String(Files.readAllBytes(file),UTF_8).trim
  def commit(from: Path,to: Path): Unit = {
    require(!Files.exists(to),s"Refusing to replace $to")
    Files.move(from,to,StandardCopyOption.ATOMIC_MOVE)
  }

  def ingest(spark: SparkSession, source: Path, root: Path): Batch = {
    val manifest = source.resolve("manifest.txt")
    val config = text(manifest).split("\n").map { line =>
      val a = line.split("=",2); a(0) -> a(1)
    }.toMap
    val delivery = config("config")
    require(delivery.matches("v1-[A-Za-z0-9-]+") && config("synthetic")=="true")
    val inputs = Contracts.schemas.keys.toVector.sorted.flatMap { name =>
      val files = parts(source.resolve(name))
      require(files.nonEmpty, s"Missing Parquet in $name")
      files.map { f =>
        require(f.getFileName.toString.matches("[A-Za-z0-9._-]+"))
        (name,source.relativize(f).toString,checksum(f))
      }
    }
    val fingerprint = MessageDigest.getInstance("SHA-256")
    val manifestHash = checksum(manifest)
    fingerprint.update(manifestHash.getBytes(UTF_8))
    inputs.foreach { case (_,rel,hash) => fingerprint.update(s"$rel\t$hash\n".getBytes(UTF_8)) }
    val id = digest(fingerprint)
    val parent = Files.createDirectories(root.resolve("bronze").resolve(delivery))
    val dest = parent.resolve(id)
    if (source.toAbsolutePath.normalize.startsWith(root.toAbsolutePath.normalize.resolve("bronze")))
      require(source.toAbsolutePath.normalize == dest.toAbsolutePath.normalize, "Bronze replay checksum mismatch")
    val rows = Contracts.schemas.keys.map(k => k -> config(k).toLong).toMap
    if (!Files.exists(dest)) {
      val stage = Files.createTempDirectory(parent,".ingest-")
      val now = Instant.now.toString
      Files.copy(manifest,stage.resolve("manifest.txt"))
      require(checksum(stage.resolve("manifest.txt"))==manifestHash)
      val audit = inputs.map { case (name,rel,hash) =>
        val out = stage.resolve(rel)
        Files.createDirectories(out.getParent)
        Files.copy(source.resolve(rel),out)
        require(checksum(out)==hash,s"Source changed while copying $rel")
        val file = HadoopInputFile.fromPath(new org.apache.hadoop.fs.Path(out.toUri),
          spark.sparkContext.hadoopConfiguration)
        val parquet = ParquetFileReader.open(file)
        val count = try parquet.getRecordCount finally parquet.close()
        name -> (count, Seq(rel,"synthetic-generator",now,id,now.take(10),hash,"v1",count.toString).mkString("\t"))
      }
      rows.foreach { case (name,n) =>
        require(audit.filter(_._1==name).map(_._2._1).sum==n,s"Manifest mismatch for $name")
      }
      val header = "sourceFile\tsourceSystem\tingestedUtc\tbatchId\tprocessingDate\tsha256\tschemaVersion\trows"
      put(stage.resolve("files.tsv"), (header +: audit.map(_._2._2)).mkString("\n")+"\n")
      put(stage.resolve("ingested"),now)
      commit(stage,dest)
    } else {
      require(checksum(dest.resolve("manifest.txt"))==manifestHash, "Bronze manifest changed")
      inputs.foreach { case (_,rel,h) => require(checksum(dest.resolve(rel))==h,s"Bronze changed: $rel") }
      require(Contracts.schemas.keys.iterator.map(k => parts(dest.resolve(k)).size).sum==inputs.size,"Extra Bronze files")
    }
    Batch(dest,id,delivery,text(dest.resolve("ingested")),rows)
  }

  def read(spark: SparkSession,batch: Batch,name: String) = {
    val dir = batch.path.resolve(name)
    parts(dir).foreach(f => Contracts.check(name,spark.read.parquet(f.toString).schema))
    spark.read.schema(Contracts.schemas(name)).parquet(dir.toString)
      .withColumn("sourceFile",concat(lit(name+"/"),regexp_extract(input_file_name(),"([^/]+)$",1)))
  }
}
