package aeroflow

import java.sql.{Date, Timestamp}
import org.apache.spark.sql.{DataFrame, Dataset}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

// Planned time is immutable; changes to actual departure never change identity.
case class Operation(carrier: String, service: String, origin: String, destination: String,
                     scheduledUtc: Timestamp, status: String, revision: Long)
case class Boarding(traveller: String, carrier: String, service: String, origin: String,
                    destination: String, scheduledUtc: Timestamp)
case class Leg(traveller: String, occurrence: String, departed: Timestamp,
               originCountry: String, arrivalCountry: String)

object Analytics {
  val key = Seq("carrier", "service", "origin", "destination", "scheduledUtc")

  // Input contract: revisions increase per key. Refuse ambiguous latest records.
  def current(input: Dataset[Operation]): DataFrame = {
    val w = Window.partitionBy(key.map(col): _*)
    val latest = input.toDF.distinct()
      .withColumn("latest", max("revision").over(w))
      .filter(col("revision") === col("latest")).drop("latest")
    val invalid = col("scheduledUtc").isNull || col("revision").isNull ||
      key.dropRight(1).map(k => col(k).isNull || length(trim(col(k))) === 0).reduce(_ || _) ||
      col("status").isNull || !col("status").isin("OPERATED", "CANCELLED", "SCHEDULED")
    require(input.toDF.filter(invalid).take(1).isEmpty, "Invalid operation")
    require(latest.groupBy(key.map(col): _*).count().filter("count > 1").take(1).isEmpty,
      "Conflicting latest operation")
    latest
  }

  def volume(ops: DataFrame, breakdown: String*): DataFrame = {
    val month = date_trunc("month", col("scheduledUtc")).as("month")
    ops.groupBy((Seq(month) ++ breakdown.map(col)): _*).agg(
      count(lit(1)).as("scheduled"),
      sum(when(col("status") === "OPERATED", 1).otherwise(0)).as("operated"),
      sum(when(col("status") === "CANCELLED", 1).otherwise(0)).as("cancelled"))
  }

  def members(ops: DataFrame, events: Dataset[Boarding]): DataFrame =
    events.toDF.filter(length(trim(col("traveller"))) > 0).distinct()
      .join(ops.filter(col("status") === "OPERATED"), key, "left_semi")

  def frequent(memberships: DataFrame, top: Int): DataFrame = {
    require(top > 0)
    memberships.groupBy("traveller").count().orderBy(desc("count"), asc("traveller")).limit(top)
  }

  // Include the first destination after leaving the excluded country.
  // An unknown arrival or discontinuity prevents stitching separate journeys together.
  def segments(legs: Dataset[Leg], excluded: Set[String]): DataFrame = {
    segmentRows(legs.toDF.distinct(), excluded)
  }

  def segmentRows(legs: DataFrame, excluded: Set[String]): DataFrame = {
    val deny = excluded.toSeq.map(_.trim.toUpperCase(java.util.Locale.ROOT))
    val w = Window.partitionBy("traveller").orderBy("departed", "occurrence")
    val rows = w.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    def country(field: String) = upper(trim(col(field)))
    val prepared = legs
      .withColumn("src", country("originCountry")).withColumn("dst", country("arrivalCountry"))
      .withColumn("previous", lag("dst", 1).over(w))
    val stop = col("dst").isNull || length(col("dst")) === 0 || col("dst").isin(deny: _*)
    val broken = if (legs.columns.contains("broken")) col("broken") else lit(false)
    val start = broken || stop || col("previous").isNull || col("src").isNull ||
      col("src").isin(deny: _*) || col("src") =!= col("previous")
    val valid = prepared.withColumn("segment", sum(when(start, 1).otherwise(0)).over(rows))
      .filter(!stop)
    val grouped = valid.groupBy("traveller", "segment")
    val legsCount = count(lit(1)).as("legs")
    val countries = countDistinct("dst").as("countries")
    if (!legs.columns.contains("destination")) grouped.agg(legsCount, countries)
    else grouped.agg(legsCount, countries, countDistinct("destination").as("uniqueAirports"),
      sort_array(collect_list(struct(col("departed"),col("occurrence"),col("destination"),col("dst")))).as("path"))
      .selectExpr("traveller","segment","legs","countries","uniqueAirports",
        "transform(path, x -> x.destination) as destinations", "array_distinct(transform(path, x -> x.dst)) as visited")
  }

  // Only use with bounded aircraft manifests. Group size n still emits n*(n-1)/2 pairs.
  def shared(memberships: DataFrame, from: Date, until: Date, n: Int,
             inclusive: Boolean): DataFrame = {
    require(until.after(from) && n > 0)
    val rows = memberships.filter(to_date(col("scheduledUtc")) >= from && to_date(col("scheduledUtc")) < until)
    // Each qualifying passenger must individually have enough flights in scope.
    val minimum = if (inclusive) n.toLong else n.toLong + 1
    val eligible = if (minimum == 1) rows else {
      val repeat = rows.groupBy("traveller").count().where(col("count") >= minimum)
      rows.join(repeat, Seq("traveller"), "left_semi")
    }
    val candidates = eligible.groupBy(key.map(col): _*)
      .agg(sort_array(collect_set("traveller")).as("roster"))
      .selectExpr("roster", "posexplode(roster) as (pos, first_id)")
      .selectExpr("first_id", "explode(slice(roster, pos + 2, size(roster))) as second_id")
    val pairs = candidates.groupBy("first_id", "second_id").count()
    pairs.filter(if (inclusive) col("count") >= n else col("count") > n)
  }
}
