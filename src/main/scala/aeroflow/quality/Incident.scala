package aeroflow.quality

import aeroflow.RuntimeConfig
import aeroflow.lake.{Bronze,Contracts,Pipeline}
import java.nio.file.{Files,Path,Paths}
import org.apache.spark.sql.{DataFrame,SparkSession}
import org.apache.spark.sql.functions._
import scala.collection.JavaConverters._

object Incident {
  val expected = Map("missing" -> "Missing source directory", "empty" -> "EMPTY_SOURCE",
    "volume" -> "VOLUME_DROP", "schema" -> "Schema drift", "interrupt" -> "Interrupted before commit")
  val scenarios = expected.keySet ++ Set("records","late")
  val rules = Set("MISSING_FLIGHT_ID","INVALID_ROUTE","UNKNOWN_AIRLINE","INVALID_TIMELINE",
    "CAPACITY","CONFLICTING_STATUS","DUPLICATE","ORPHAN_BOOKING","INVALID_BOARDING_TIME")

  private def corrupt(name: String, df: DataFrame): DataFrame = {
    val sample = df.orderBy("occurrence").limit(1)
    name match {
      case "flight_schedules" => df.unionByName(sample.withColumn("origin",lit("???")))
        .unionByName(sample.withColumn("carrier",lit("UNKNOWN")))
      case "flight_occurrences" =>
        val ops = df.where("status='OPERATED'").orderBy("occurrence")
        val first = ops.limit(1)
        df.unionByName(first.withColumn("status",lit("CANCELLED")))
          .unionByName(first.withColumn("occurrence",lit("")))
          .unionByName(ops.limit(2).except(first).withColumn("load",lit(9999)))
          .unionByName(ops.limit(3).except(ops.limit(2)).withColumn("arrived",expr("departed - interval 1 hour")))
      case "bookings" => df.unionByName(sample.withColumn("occurrence",lit("UNKNOWN")))
      case "passenger_flight_events" =>
        val last = df.orderBy(desc("occurrence"),asc("eventId")).limit(1)
        df.unionByName(last).unionByName(last
          .withColumn("boardedUtc",expr("departed + interval 1 minute")))
    }
  }

  // Each attempt has its own source tree. The generator fixture is read-only.
  def inject(spark: SparkSession, clean: Path, root: Path, scenario: String): Path = {
    require(scenarios(scenario))
    val source = Files.createDirectories(root.resolve("incoming"))
    var manifest = Bronze.text(clean.resolve("manifest.txt"))
    val affected = Set("flight_schedules","flight_occurrences","bookings","passenger_flight_events")
    Contracts.schemas.keys.foreach { name =>
      val in = clean.resolve(name)
      val out = source.resolve(name)
      val change = if (scenario=="records") affected(name)
        else if (scenario=="schema") name=="aircraft"
        else Set("missing","volume","empty")(scenario) && name=="bookings"
      if (!change) {
        Files.createDirectories(out)
        val files = Files.list(in)
        try files.iterator.asScala.filter(_.toString.endsWith(".parquet"))
          .foreach(f => Files.copy(f,out.resolve(f.getFileName))) finally files.close()
      } else if (scenario!="missing") {
        val df = spark.read.parquet(in.toString)
        val changed = scenario match {
          case "volume" => df.limit(5000)
          case "empty" => df.limit(0)
          case "schema" => df.drop("seats")
          case "records" => corrupt(name,df)
        }
        changed.write.parquet(out.toString)
        val count = spark.read.parquet(out.toString).count()
        manifest = manifest.replaceAll(s"(?m)^$name=[0-9]+",s"$name=$count")
      }
    }
    Bronze.put(source.resolve("manifest.txt"),manifest+"\n")
    source
  }

  def simulate(spark: SparkSession, clean: Path, root: Path, scenario: String): Unit = {
    val input = inject(spark,clean,root,scenario)
    val policy = if (scenario=="late") Policy(maxLatePercent=1) else Policy()
    val result = try {
      Some(Pipeline.run(spark,input,root,policy=policy,beforeCommit = stage => {
        if (scenario=="interrupt") {
          require(Bronze.text(stage.resolve("status"))=="READY")
          throw new IllegalStateException("Interrupted before commit")
        }
      }))
    } catch {
      case e: IllegalArgumentException if expected.get(scenario).exists(e.getMessage.contains) => None
      case e: IllegalStateException if scenario=="interrupt" && e.getMessage==expected(scenario) => None
    }
    require(result.isEmpty == expected.contains(scenario))
    result.foreach { path =>
      require(Bronze.text(path.resolve("status"))=="HELD" && !Files.exists(path.resolve("gold")))
      val bad = spark.read.parquet(path.resolve("quarantine").toString)
      if (scenario=="records") {
        val observed = bad.select("rule").distinct().collect().map(_.getString(0)).toSet
        require(rules.subsetOf(observed),s"Missing rules: ${rules -- observed}")
        require(bad.where("sourceFile IS NULL OR reason IS NULL OR processedUtc IS NULL OR rawRecord IS NULL OR batchId IS NULL").isEmpty)
      } else require(Bronze.text(path.resolve("checks.txt")).contains("LATE_LIMIT"))
      Bronze.put(root.resolve("held"),path.toString)
    }
    Bronze.put(root.resolve("scenario"),scenario)
  }

  def recover(spark: SparkSession, clean: Path, root: Path): Unit = {
    val scenario = Bronze.text(root.resolve("scenario"))
    // A policy review needs a separate evaluation of the very same source bytes.
    val target = if (scenario=="late") root.resolve("review") else root
    val source = if (scenario=="interrupt") root.resolve("incoming") else clean
    val ready = Pipeline.run(spark,source,target)
    require(Bronze.text(ready.resolve("status"))=="READY")
    val facts = spark.read.parquet(ready.resolve("gold/fact_passenger_journeys").toString)
    val events = spark.read.parquet(clean.resolve("passenger_flight_events").toString)
    val keys = events.columns.map(col)
    val actual = facts.select(keys:_*)
    val wanted = events.select(keys:_*)
    require(actual.exceptAll(wanted).isEmpty && wanted.exceptAll(actual).isEmpty)
    require(Pipeline.run(spark,source,target)==ready)
    println(s"Recovered $scenario with ${facts.count()} journeys. Replay reused $ready")
  }

  def main(args: Array[String]): Unit = {
    val name = sys.env.getOrElse("INCIDENT","records")
    require(scenarios(name))
    val base = Files.createDirectories(Paths.get("var","incidents",name).toAbsolutePath)
    val clean = Paths.get("var","generated",Pipeline.default).toAbsolutePath
    val spark = RuntimeConfig.session("AeroFlow incident drill")
    try {
      val latest = base.resolve("latest")
      if (args.head=="simulate") {
        val root = Files.createTempDirectory(base,"run-")
        simulate(spark,clean,root,name)
        Bronze.put(latest,root.getFileName.toString)
      }
      val root = base.resolve(Bronze.text(latest))
      if (args.head=="recover") recover(spark,clean,root)
      println(Bronze.text(root.resolve("attempts.tsv")))
      if (Files.exists(root.resolve("held"))) {
        val held = Paths.get(Bronze.text(root.resolve("held")))
        println(Bronze.text(held.resolve("checks.txt")))
        spark.read.parquet(held.resolve("quarantine").toString).groupBy("sourceTable","rule").count().show(false)
      }
    } finally spark.stop()
  }
}
