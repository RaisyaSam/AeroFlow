package aeroflow.lake

import aeroflow.quality.Policy

import java.nio.file.Path
import java.sql.Timestamp
import java.time.Instant
import org.apache.spark.sql.{DataFrame,SparkSession}
import org.apache.spark.sql.functions._

object Gold {
  // Observation-time history. A new snapshot closes changed or missing members.
  def history(current: DataFrame, previous: Option[DataFrame], at: Timestamp): DataFrame = {
    val incoming = current.select("traveller","tier")
    val fresh = incoming.withColumn("validFrom",lit(at)).withColumn("validTo",lit(null).cast("timestamp"))
    previous match {
      case None => fresh
      case Some(old) =>
        val keys = Seq("traveller","tier")
        val active = old.where("validTo IS NULL")
        val same = active.join(incoming,keys,"left_semi")
        val closed = active.join(incoming,keys,"left_anti").withColumn("validTo",lit(at))
        val opened = fresh.join(active,keys,"left_anti")
        old.where("validTo IS NOT NULL").unionByName(same).unionByName(closed).unionByName(opened)
    }
  }

  def publish(t: Map[String,DataFrame], batch: Batch, stage: Path, previous: Option[Path], policy: Policy): Boolean = {
    val spark = t("airports").sparkSession
    import spark.implicits._
    val bad = spark.read.parquet(stage.resolve("quarantine").toString)
    val flights = t("flight_occurrences")
    val events = t("passenger_flight_events")
    val counts = events.groupBy("occurrence").agg(count(lit(1)).as("boardings"),
      countDistinct("traveller").as("people"),countDistinct("seat").as("seatCount"))
    val recon = flights.join(counts,Seq("occurrence"),"left").na.fill(0L,Seq("boardings","people","seatCount"))
    val mismatch = recon.where("load <> boardings OR load <> people OR load <> seatCount").count()
    val late = events.where("late").count()
    val totals = batch.rows.toSeq.toDF("sourceTable","inputRows")
    val quality = totals.join(bad.groupBy("sourceTable").agg(count(lit(1)).as("rejected"),
      sum(when(!$"rule".isin("DUPLICATE","SUPERSEDED"),1L).otherwise(0L)).as("invalid")),
      Seq("sourceTable"),"left").na.fill(0L)
      .withColumn("accepted",$"inputRows"-$"rejected")
      .withColumn("lateRows",when($"sourceTable"==="passenger_flight_events",late).otherwise(0L))
      .withColumn("batchId",lit(batch.id))
    quality.write.parquet(stage.resolve("quality").toString)
    val audit = spark.read.parquet(stage.resolve("quality").toString)
    val invalid = audit.agg(sum("invalid")).first().getLong(0)
    val duplicates = flights.groupBy(aeroflow.Analytics.key.map(col):_*).count().where("count>1").take(1).nonEmpty
    val missing = flights.where("delayMinutes > 0").join(t("flight_delays"),Seq("occurrence"),"left_anti")
      .select("occurrence").unionByName(flights.where("status='CANCELLED'")
        .join(t("cancellations"),Seq("occurrence"),"left_anti").select("occurrence")).take(1).nonEmpty
    val incomplete = flights.join(t("operational_events").groupBy("occurrence").count(),Seq("occurrence"),"left")
      .where("count IS NULL OR count <> IF(status='CANCELLED',1,2)").take(1).nonEmpty
    val scheduled = t("flight_schedules").join(flights,Seq("occurrence"),"left_anti").take(1).isEmpty
    val copies = bad.where("rule='DUPLICATE'").count()
    val breaches = policy.breaches(events.count(),late,copies)
    val ready = breaches.isEmpty && scheduled && invalid==0 && mismatch==0 && !duplicates && !missing && !incomplete &&
      batch.rows("flight_occurrences")>0
    val summary = s"limits=${breaches.mkString(",")} copies=$copies invalid=$invalid manifestMismatches=$mismatch late=$late duplicateKeys=$duplicates missingDetails=$missing incompleteHistory=$incomplete scheduleCoverage=$scheduled"
    Bronze.put(stage.resolve("checks.txt"),summary+"\n")
    println(summary)
    if (!ready) return false

    val gold = stage.resolve("gold")
    def save(name: String,df: DataFrame): Unit = {
      df.write.parquet(gold.resolve(name).toString)
      println(s"Gold $name")
    }
    def route = concat_ws("-",$"origin",$"destination")
    val ops = flights.withColumn("route",route).withColumn("serviceDate",to_date($"localDeparture"))
    save("dim_airport",t("airports").select("code","city","country","zone"))
    save("dim_airline",t("airlines").select("carrier"))
    save("dim_aircraft",t("aircraft").select("aircraft","seats"))
    save("dim_route",ops.select("route","origin","destination").distinct())
    save("dim_date",ops.select("serviceDate").distinct().selectExpr("serviceDate","year(serviceDate) as year",
      "month(serviceDate) as month","dayofweek(serviceDate) as weekday"))
    val prior = previous.map(p => spark.read.parquet(p.resolve("gold/dim_passenger").toString))
    save("dim_passenger",history(t("passenger_profiles"),prior,Timestamp.from(Instant.parse(batch.ingested))))
    val dim = spark.read.parquet(gold.resolve("dim_passenger").toString).where("validTo IS NULL")
    val legs = events.join(ops.select("occurrence","route","serviceDate"),Seq("occurrence"))
      .join(dim.select("traveller","validFrom"),Seq("traveller"))
    save("fact_flight_operations",ops.drop("latest","conflict","sourceFile"))
    save("fact_passenger_journeys",legs.drop("sourceFile"))
    save("fact_flight_delays",t("flight_delays").drop("sourceFile"))
    def performance(cols: String*) = ops.groupBy(cols.map(col):_*).agg(count(lit(1)).as("scheduled"),
      sum(when($"status"==="OPERATED",1).otherwise(0)).as("operated"),
      sum(when($"status"==="CANCELLED",1).otherwise(0)).as("cancelled"),
      sum("load").as("passengers"),sum("delayMinutes").as("delayMinutes"))
    save("agg_daily_airport_performance",performance("serviceDate","origin"))
    save("agg_route_performance",performance("route"))
    save("agg_monthly_passenger_demand",legs.groupBy(trunc($"serviceDate","month").as("month"),$"route")
      .agg(count(lit(1)).as("boardings"),countDistinct("traveller").as("travellers")))
    save("agg_data_quality_metrics",audit)
    true
  }
}
