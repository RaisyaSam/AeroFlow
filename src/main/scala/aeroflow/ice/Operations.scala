package aeroflow.ice

import aeroflow.lake.{Bronze,Pipeline}
import java.nio.file.Paths
import java.time.LocalDate
import org.apache.spark.sql.functions._

/** CLI entry points shared by operators and the optional Airflow adapter. */
object Operations {
  def main(args: Array[String]): Unit = {
    val env = sys.env
    val delivery = env.getOrElse("DELIVERY",Pipeline.default)
    require(delivery.matches("v1-(small|medium|large)--?[0-9]+-(normal|skewed)-[A-Z]{3}-clean"))
    val name = "journeys_" + delivery.toLowerCase(java.util.Locale.ROOT).replace('-','_')
    val spark = Store.session()
    try {
      val t = new JourneyTable(spark,name)
      args.toList match {
        case List("check") =>
          val id = env("LAKE_BATCH")
          require(id.matches("[a-f0-9]{64}"))
          val path = Paths.get("var","lake","batches",delivery,id)
          require(Bronze.text(path.resolve("status"))=="READY")
          val from = LocalDate.parse(env("FROM_DATE"))
          val until = LocalDate.parse(env("UNTIL_DATE"))
          require(from.isBefore(until))
          val fields = Seq("eventId","traveller","occurrence","seat","scheduledUtc","departed",
            "boardedUtc","receivedUtc","late").map(col)
          // Iceberg has no local service date. Scope the target by Gold membership
          // rather than treating UTC midnight as the airport's day boundary.
          val expected = spark.read.parquet(path.resolve("gold/fact_passenger_journeys").toString)
            .where(col("serviceDate") >= lit(java.sql.Date.valueOf(from)) &&
                   col("serviceDate") < lit(java.sql.Date.valueOf(until))).select(fields:_*).cache()
          val actual = t.rows.join(expected.select("eventId"),Seq("eventId"),"left_semi").select(fields:_*)
          val missing = expected.exceptAll(actual).count()
          val extra = actual.exceptAll(expected).count()
          println(s"Interval [$from,$until) snapshot=${t.current} expected=${expected.count()} missing=$missing extra=$extra")
          require(missing==0 && extra==0,"Interval differs from Gold")
        case List("compact") =>
          val before = t.current
          require(before>0,"Load the journey table before maintenance")
          val files = t.files.count()
          spark.sql(s"""CALL af.system.rewrite_data_files(table => 'aviation.$name',
            options => map('min-input-files','2'))""").show(false)
          val old = t.at(before)
          val now = t.rows
          require(old.exceptAll(now).isEmpty && now.exceptAll(old).isEmpty,"Maintenance changed rows")
          println(s"Maintenance before=$before after=${t.current} files=$files remaining=${t.files.count()} differences=0")
        case _ => sys.error("Specify check or compact")
      }
    } finally spark.stop()
  }
}
