package aeroflow

import java.sql.Date
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

case class Scope(top: Int = 100, excluded: Set[String] = Set("MY"),
                 from: Date = Date.valueOf("2025-01-01"), until: Date = Date.valueOf("2025-07-01"),
                 minimum: Int = 2, inclusive: Boolean = true) {
  require(top > 0 && minimum > 0 && until.after(from))
}

object Reports {
  // OurAirports airports.csv, latitude_deg and longitude_deg. No runtime downloads.
  val coords = Seq(("KUL",2.74558,101.709999),("SIN",1.35019,103.994003),
    ("BKK",13.6811,100.747002),("CGK",-6.12557,106.655998),("HND",35.549678,139.786958),
    ("ICN",37.469101,126.450996),("LHR",51.470748,-0.459909),
    ("DXB",25.24979,55.370992),("SYD",-33.946098,151.177002))

  def volume(ops: DataFrame): DataFrame = {
    val expanded = ops.withColumn("dimension", explode(array(lit("network:all"),
      concat(lit("origin:"),col("origin")), concat(lit("destination:"),col("destination")),
      concat(lit("airline:"),col("carrier")), concat(lit("route:"),col("origin"),lit("-"),col("destination")))))
    val monthly = Analytics.volume(expanded, "dimension")
    val w = Window.partitionBy("dimension").orderBy(year(col("month"))*12 + month(col("month")))
    Seq(("mom",1L),("yoy",12L)).foldLeft(monthly) { case (df,(name,offset)) =>
      val prior = name + "Prior"
      df.withColumn(prior, max("operated").over(w.rangeBetween(-offset,-offset)))
        .withColumn(name+"Pct", when(col(prior)>0,
          round((col("operated")-col(prior))*100.0/col(prior),2)))
    }
  }

  def enrich(boarded: DataFrame, airports: DataFrame): DataFrame = {
    val spark = boarded.sparkSession
    import spark.implicits._
    val geo = airports.join(coords.toDF("code","lat","lon"), Seq("code"))
    def ports(side: String) = broadcast(geo.select($"code".as(side), $"country".as(side+"Country"),
      radians($"lat").as(side+"Lat"), radians($"lon").as(side+"Lon")))
    val h = pow(sin(($"destinationLat"-$"originLat")/2),2) +
      cos($"originLat")*cos($"destinationLat")*pow(sin(($"destinationLon"-$"originLon")/2),2)
    val w = Window.partitionBy("traveller").orderBy("departed","occurrence")
    boarded.join(ports("origin"),Seq("origin")).join(ports("destination"),Seq("destination"))
      .withColumnRenamed("destinationCountry","arrivalCountry")
      .withColumn("km", asin(sqrt(least(lit(1.0),h)))*12742.0)
      .withColumn("gap", unix_timestamp($"departed") - lag(unix_timestamp($"arrived"),1).over(w))
      .withColumn("broken", !($"origin" <=> lag($"destination",1).over(w)) || $"gap".isNull || $"gap" < 2700)
      .withColumn("connection", !$"broken" && $"gap" <= 21600)
      .drop("originLat","destinationLat","originLon","destinationLon")
  }

  def passengers(legs: DataFrame): DataFrame = {
    def unique(a: String,b: String) = size(array_union(collect_set(a),collect_set(b)))
    legs.groupBy("traveller").agg(count(lit(1)).as("flights"),
      unique("origin","destination").as("airports"),unique("originCountry","arrivalCountry").as("countries"),
      round(sum("km"),2).as("distanceKm"), sum(col("connection").cast("int")).as("connections"),
      sort_array(collect_list(when(col("connection"),col("origin")))).as("via"))
  }

  def costs(m: DataFrame): DataFrame = m.groupBy((Analytics.key :+ "occurrence").map(col):_*).agg(countDistinct("traveller").as("people"))
    .withColumn("candidates", expr("people * (people - 1) DIV 2"))

  def read(spark: SparkSession, root: String): Map[String,DataFrame] =
    Seq("flight_occurrences","passenger_flight_events","bookings","airports","aircraft")
      .map(name => name -> spark.read.schema(lake.Contracts.schemas(name)).parquet(s"$root/$name")).toMap

  // Caller owns the cached inputs until the last report action completes.
  def build(t: Map[String,DataFrame], scope: Scope): Map[String,DataFrame] = {
    val spark = t("airports").sparkSession
    import spark.implicits._
    val raw = t("flight_occurrences").distinct()
    val ids = Analytics.key ++ Seq("revision","status")
    val latest = Analytics.current(raw.select(ids.map(col):_*).as[Operation])
    val ops = raw.join(latest,ids).cache()
    require(ops.groupBy(Analytics.key.map(col):_*).count().where("count > 1").take(1).isEmpty,
      "Ambiguous occurrence metadata")
    val events = t("passenger_flight_events")
    val checked = events.where($"boardedUtc" < $"departed" && length(trim($"traveller")) > 0)
      .join(t("bookings"), Seq("traveller","booking","occurrence","seat"), "left_semi")
    val flying = ops.where($"status" === "OPERATED")
    val fields = Analytics.key ++ Seq("occurrence","departed")
    val boarded = checked.select((fields :+ "traveller").map(col):_*).distinct()
      .join(flying.select((fields :+ "arrived").map(col):_*),fields)
    val legs = enrich(boarded,t("airports")).cache()
    val counts = costs(legs).cache()
    val mismatch = flying.join(t("aircraft"),Seq("aircraft"),"left")
      .join(counts,Analytics.key :+ "occurrence","left")
      .where($"seats".isNull || $"load" > $"seats" || coalesce($"people",lit(0)) =!= $"load")
    require(mismatch.take(1).isEmpty,"Incomplete or over-capacity manifest")
    val profiles = passengers(legs).cache()
    val segments = Analytics.segmentRows(legs,scope.excluded).cache()
    val longest = segments.groupBy("traveller").agg(max("legs").as("longestRun"),
      max("countries").as("mostCountries"))
    val members = legs.select((Analytics.key :+ "traveller").map(col):_*)
    def pairs(a: Date,b: Date) = Analytics.shared(members,a,b,scope.minimum,scope.inclusive)
    Map("volume" -> volume(ops), "passengers" -> profiles,
      "top" -> Analytics.frequent(members,scope.top),
      "segments" -> segments, "longest" -> profiles.select("traveller")
        .join(longest,Seq("traveller"),"left").na.fill(0L),
      "pair_cost" -> counts, "pairs_window" -> pairs(scope.from,scope.until),
      "pairs_all" -> pairs(Date.valueOf("0001-01-01"),Date.valueOf("9999-12-31")))
  }
}
