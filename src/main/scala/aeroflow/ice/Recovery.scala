package aeroflow.ice

import org.apache.spark.sql.{DataFrame,SparkSession}
import org.apache.spark.sql.functions._

object Recovery {
  def exercise(spark: SparkSession, name: String): Unit = {
    val t = new JourneyTable(spark,name)
    val root = if (Store.distributed) "/opt/spark/fixture" else "var/generated/"+aeroflow.lake.Pipeline.default
    val base = spark.read.parquet(root+"/passenger_flight_events")
      .where("eventId < 60 OR (eventId >= 1000 AND eventId < 1060)")
      .withColumn("sourceVersion",lit(1L)).withColumn("late",expr("receivedUtc > departed + interval 24 hours")).cache()
    try {
      t.init()
      require(t.current==0)
      val initial = base.where("NOT late")
      val delayed = base.where("late")
      val a = t.merge(initial,"initial")
      require(t.rows.count()==60)
      val original = t.watermark
      t.evolve()
      val b = t.merge(delayed,"late")
      require(t.rows.count()==120 && t.at(a).count()==60)
      require(t.files.select("spec_id").distinct().count()==2)
      require(t.merge(delayed,"late")==b)
      val mark = t.watermark
      val fix = base.where("eventId=0").withColumn("sourceVersion",lit(2L))
        .withColumn("boardedUtc",expr("boardedUtc - interval 1 minute"))
        .withColumn("review",lit("CORRECTED"))
        .withColumn("receivedUtc",expr("timestamp '2026-01-15 00:00:00'"))
      val failed = scala.util.Try(t.merge(fix,"correction",failBeforePublish=true))
      require(failed.failed.toOption.exists(e => e.getMessage.contains("Injected failure after staging")))
      require(t.current==b && t.watermark==mark)
      val c = t.merge(fix,"correction")
      require(t.rows.where("review='CORRECTED'").count()==1 && t.at(b).where("review is not null").count()==0)
      require(t.watermark.after(mark))
      t.rollback(b)
      require(t.current==b && t.watermark==mark && t.rows.where("review is not null").count()==0)
      require(t.at(c).where("review='CORRECTED'").count()==1)
      val replay = t.merge(fix,"correction")
      require(t.merge(fix,"correction")==replay && t.merge(base,"old_delivery")==replay)
      require(t.rows.count()==120 && t.rows.select("eventId").distinct().count()==120)
      println(s"Recovery verified. Initial watermark $original, before correction $mark, final ${t.watermark}")
    } finally base.unpersist()
  }

  def main(args: Array[String]): Unit = {
    val spark = Store.session()
    try exercise(spark,"demo_"+System.currentTimeMillis()) finally spark.stop()
  }
}
