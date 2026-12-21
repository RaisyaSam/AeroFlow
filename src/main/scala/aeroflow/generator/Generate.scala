package aeroflow.generator

import aeroflow.RuntimeConfig
import java.nio.file.{Files, Paths, StandardCopyOption}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

object Generate {
  def tables(spark: SparkSession, c: Config, partitions: Int): Map[String, DataFrame] = {
    import spark.implicits._
    val flights = spark.range(0, c.rows / 1000, 1, partitions)
      .flatMap(index => Network.block(c,index)).toDF()
    val operated = flights.filter($"status" === "OPERATED")
    val seats = operated.withColumn("seat", explode(sequence(lit(1), $"load")))
      .withColumn("eventId", $"firstEvent" + $"seat" - 1)
      .withColumn("connecting", $"seat" <= $"connections")
      .withColumn("person", when($"connecting", $"firstEvent" - ($"firstEvent" % 1000) + $"seat" - 1)
        .otherwise($"eventId"))
      .withColumn("traveller", concat(lit("SYN-"), $"person"))
      .withColumn("booking", concat(lit("B-"), $"eventId"))
    val boarded = seats.selectExpr("eventId","booking","traveller","occurrence","seat",
      "carrier","service","origin","destination","scheduledUtc","departed","connecting",
      "departed - interval 20 minutes as boardedUtc",
      "case when late then departed + interval 2 days else departed + interval 5 minutes end as receivedUtc")
    val events = if (!c.faults) boarded else boarded
      .withColumn("occurrence", when($"eventId" === 1, "UNKNOWN").otherwise($"occurrence"))
      .withColumn("boardedUtc", when($"eventId" === 2, expr("departed + interval 1 hour")).otherwise($"boardedUtc"))
      .unionByName(boarded.where($"eventId" === 0))
    val cancelled = flights.filter($"status" === "CANCELLED")
      .selectExpr("occurrence", "scheduledUtc - interval 4 hours as cancelledUtc", "'TECHNICAL' as reason")
    Map(
      "airports" -> Network.airports.toDF(),
      "airlines" -> Network.carriers.toDF("carrier"),
      "aircraft" -> Network.equipment.toDF(),
      "flight_schedules" -> flights.select("occurrence","carrier","service","origin","destination",
        "scheduledUtc","plannedArrival","aircraft"),
      "flight_occurrences" -> flights.drop("firstEvent","connections","late"),
      "passenger_profiles" -> seats.filter(!$"connecting").selectExpr("traveller",
        "case when person % 7 = 0 then 'FREQUENT' else 'STANDARD' end as tier"),
      "bookings" -> seats.selectExpr("booking","traveller","occurrence","seat",
        "timestamp_seconds(unix_seconds(scheduledUtc) - (2 + person % 60) * 86400) as bookedUtc"),
      "passenger_flight_events" -> events,
      "flight_delays" -> flights.where($"delayMinutes" > 0).selectExpr("occurrence","delayMinutes",
        "case when delayMinutes > 45 then 'WEATHER' else 'CONGESTION' end as reason"),
      "cancellations" -> cancelled,
      "operational_events" -> operated.selectExpr("occurrence","'DEPARTED' as kind","departed as eventUtc")
        .unionByName(operated.selectExpr("occurrence","'ARRIVED' as kind","arrived as eventUtc"))
        .unionByName(cancelled.selectExpr("occurrence","'CANCELLED' as kind","cancelledUtc as eventUtc"))
    )
  }

  def main(args: Array[String]): Unit = {
    val env = sys.env
    val c = Config(env.getOrElse("SIZE","small"), env.getOrElse("SEED","42").toLong,
      env.getOrElse("SCENARIO","normal"), env.getOrElse("HUB","KUL"),
      env.getOrElse("FAULTS","false").toBoolean)
    val root = Files.createDirectories(Paths.get("var","generated"))
    val target = root.resolve(c.id)
    require(!Files.exists(target), s"$target already exists. Choose another seed or reuse the delivery.")
    val temp = Files.createTempDirectory(root, ".building-")
    val spark = RuntimeConfig.session("Synthetic aviation generator")
    try {
      require(spark.sparkContext.isLocal, "Local filesystem export requires local Spark")
      val parts = math.max(2, (c.rows / 250000).toInt)
      val frames = tables(spark, c, parts)
      val counts = frames.toSeq.sortBy(_._1).map { case (name, df) =>
        val path = temp.resolve(name).toString
        df.write.parquet(path)
        val n = spark.read.parquet(path).count()
        println(s"$name=$n")
        name -> n
      }.toMap
      require(counts("passenger_flight_events") == c.rows + (if (c.faults) 1 else 0))
      val traffic = spark.read.parquet(temp.resolve("passenger_flight_events").toString)
        .groupBy("origin").count().orderBy("origin").collect()
        .map(r => s"origin.${r.getString(0)}=${r.getLong(1)}")
      val manifest = Seq("synthetic=true", s"config=${c.id}") ++
        counts.toSeq.sorted.map { case (k,v) => s"$k=$v" } ++ traffic
      Files.write(temp.resolve("manifest.txt"), manifest.mkString("", "\n", "\n").getBytes("UTF-8"))
      Files.move(temp, target, StandardCopyOption.ATOMIC_MOVE)
      println(s"Synthetic dataset: $target; ${traffic.mkString(" ")}")
    } finally spark.stop()
  }
}
