package aeroflow.ice

import java.nio.file.{Files,Paths}
import scala.collection.JavaConverters._
import aeroflow.lake.{Bronze, Pipeline}
import org.apache.spark.sql.functions._

/** Independent full-source comparison for a completed load. */
object Reconcile {
  def main(args: Array[String]): Unit = {
    val delivery = sys.env.getOrElse("DELIVERY",Pipeline.default)
    require(delivery.matches("v1-(small|medium|large)--?[0-9]+-(normal|skewed)-[A-Z]{3}-clean"))
    val base = Paths.get("var","lake","batches",delivery)
    val files = Files.list(base)
    val matches = try files.iterator.asScala.filter { p =>
      val id = p.getFileName.toString
      id.matches("[a-f0-9]{64}") && sys.env.get("LAKE_BATCH").forall(_ == id) &&
        Files.exists(p.resolve("status")) && Bronze.text(p.resolve("status"))=="READY"
    }.toVector finally files.close()
    require(matches.size==1,"Select a single READY batch with LAKE_BATCH")
    val spark = Store.session()
    try {
      val name = "journeys_"+delivery.toLowerCase(java.util.Locale.ROOT).replace('-','_')
      val t = new JourneyTable(spark,name)
      val fields = Seq("eventId","traveller","occurrence","seat","scheduledUtc","departed",
        "boardedUtc","receivedUtc","late").map(col)
      val expected = spark.read.parquet(matches.head.resolve("gold/fact_passenger_journeys").toString)
        .select(fields:_*)
      val actual = t.rows.select(fields:_*)
      val missing = expected.exceptAll(actual).count()
      val unexpected = actual.exceptAll(expected).count()
      val summary = actual.agg(count(lit(1)),countDistinct("eventId"),sum(col("late").cast("long"))).first()
      println(s"rows=${summary.getLong(0)} distinct=${summary.getLong(1)} late=${summary.getLong(2)} missing=$missing unexpected=$unexpected")
      require(missing==0 && unexpected==0 && summary.getLong(0)==summary.getLong(1))
      t.files.groupBy("spec_id").agg(count(lit(1)).as("files"),sum("record_count").as("rows")).show()
    } finally spark.stop()
  }
}
