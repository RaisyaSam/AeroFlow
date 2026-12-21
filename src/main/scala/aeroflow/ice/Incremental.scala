package aeroflow.ice

import aeroflow.lake.{Bronze,Pipeline}
import java.nio.file.{Files,Paths}
import java.time.{Instant,LocalDate}
import org.apache.spark.sql.functions._
import scala.collection.JavaConverters._

object Incremental {
  def main(args: Array[String]): Unit = {
    val env = sys.env
    val delivery = env.getOrElse("DELIVERY",Pipeline.default)
    require(delivery.matches("v1-(small|medium|large)--?[0-9]+-(normal|skewed)-[A-Z]{3}-clean"),"Select a clean delivery")
    val name = "journeys_" + delivery.toLowerCase(java.util.Locale.ROOT).replace('-','_')
    val spark = Store.session()
    try {
      val t = new JourneyTable(spark,name)
      val action = args.headOption.getOrElse("load")
      def snapshot = env.getOrElse("SNAPSHOT",sys.error("Set SNAPSHOT to a snapshot ID")).toLong
      if (action=="load" || action=="incremental") t.init()
      action match {
        case "history" => t.snapshots.show(100,false)
        case "travel" => t.at(snapshot).agg(count(lit(1)),max("receivedUtc"),sum(col("late").cast("long"))).show(false)
        case "rollback" => t.rollback(snapshot)
        case "evolve" => t.evolve()
        case "load" | "incremental" =>
          val root = Paths.get("var","lake","batches",delivery)
          val list = Files.list(root)
          val candidates = try list.iterator.asScala.filter(p =>
            p.getFileName.toString.matches("[a-f0-9]{64}") && Files.exists(p.resolve("status")) &&
              Bronze.text(p.resolve("status"))=="READY").toVector finally list.close()
          val path = env.get("LAKE_BATCH") match {
            case Some(id) => candidates.find(_.getFileName.toString==id).getOrElse(sys.error("Expected a READY batch"))
            case None =>
              require(candidates.size==1,"Specify a READY LAKE_BATCH for this delivery")
              candidates.head
          }
          val batch = path.getFileName.toString
          val version = Instant.parse(Bronze.text(path.resolve("ingested"))).toEpochMilli
          val start = env.get("DAY").orElse(env.get("FROM_DATE")).map(LocalDate.parse(_))
          val end = env.get("DAY").map(d=> LocalDate.parse(d).plusDays(1))
            .orElse(env.get("UNTIL_DATE").map(LocalDate.parse(_)))
          require(start.isDefined==end.isDefined && start.forall(_.isBefore(end.get)),
            "Use DAY or a nonempty [FROM_DATE, UNTIL_DATE) interval")
          val all = spark.read.parquet(path.resolve("gold/fact_passenger_journeys").toString)
            .withColumn("sourceVersion",lit(version))
          val scoped = start.map(a=>all.where(col("serviceDate")>=lit(java.sql.Date.valueOf(a)) &&
            col("serviceDate")<lit(java.sql.Date.valueOf(end.get)))).getOrElse(all)
          val records = env.get("ARRIVALS") match {
            case Some("on-time") => scoped.where("NOT late")
            case Some("late") => scoped.where("late")
            case None => scoped
            case _ => sys.error("ARRIVALS must be on-time or late")
          }
          // Only the optional rolling scan has a bounded receipt window.
          // An explicit repair always bypasses that bound.
          val recordsToMerge = if (action=="incremental" && t.current!=0) {
            require(start.isEmpty,"Use load for historical intervals")
            val hours = env.getOrElse("LOOKBACK_HOURS","72").toLong
            require(hours>=0 && hours<=87600)
            val lower = java.sql.Timestamp.from(t.watermark.toInstant.minusSeconds(hours*3600))
            records.where(col("receivedUtc")>=lit(lower))
          } else records
          t.merge(recordsToMerge,batch)
        case _ => sys.error("Unknown action")
      }
      println(s"${t.table} snapshot=${t.current} rows=${t.rows.count()} watermark=${t.watermark}")
    } finally spark.stop()
  }
}
