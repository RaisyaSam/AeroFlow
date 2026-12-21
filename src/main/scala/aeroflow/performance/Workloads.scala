package aeroflow.performance

import org.apache.spark.sql.{DataFrame,SparkSession}
import org.apache.spark.sql.functions._

object Workloads {
  val strategies = Seq("merge","adaptive","salt","preaggregate","broadcast")

  def monthly(events: DataFrame): DataFrame =
    events.groupBy("period","origin").agg(count(lit(1)).as("passengers"),sum("seat").as("seatSum"))

  // Additive aggregates only. The two deliveries must contain disjoint event IDs.
  def update(base: DataFrame, delta: DataFrame): DataFrame =
    base.unionByName(monthly(delta)).groupBy("period","origin")
      .agg(sum("passengers").as("passengers"),sum("seatSum").as("seatSum"))

  def country(events: DataFrame, airports: DataFrame, strategy: String): DataFrame = {
    val ref = airports.select(col("code").as("origin"),col("country"))
    val keys = Seq("origin")
    val facts = events.select("eventId","origin","seat")
    val joined = strategy match {
      case "merge" | "adaptive" => facts.join(ref.hint("merge"),keys)
      case "broadcast" => facts.join(broadcast(ref),keys)
      case "salt" =>
        val hot = col("origin")==="KUL"
        val spread = facts.withColumn("salt",when(hot,pmod(col("eventId"),lit(16))).otherwise(0L))
        val expanded = ref.withColumn("salt",explode(sequence(lit(0L),when(hot,15L).otherwise(0L))))
        spread.join(expanded.hint("merge"),Seq("origin","salt"))
      case "preaggregate" =>
        return facts.groupBy("origin").agg(count(lit(1)).as("n"),sum("seat").as("seats"))
          .join(ref.hint("merge"),keys).groupBy("country")
          .agg(sum("n").as("passengers"),sum("seats").as("seatSum"))
      case _ => throw new IllegalArgumentException(strategy)
    }
    joined.groupBy("country").agg(count(lit(1)).as("passengers"),sum("seat").as("seatSum"))
  }

  def compact(spark: SparkSession, name: String): Unit = {
    require(name.matches("bench_[0-9a-f]{32}"))
    spark.sql(s"""CALL af.system.rewrite_data_files(table => 'aviation.$name',
      options => map('min-input-files','2','rewrite-all','true'))""").collect()
  }

  def median(values: Seq[Long]): Long = {
    require(values.nonEmpty && values.size%2==1)
    values.sorted.apply(values.size/2)
  }
}
