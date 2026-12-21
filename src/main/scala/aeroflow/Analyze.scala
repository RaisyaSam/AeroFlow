package aeroflow

import java.nio.file.{Files, Paths, StandardCopyOption}
import java.sql.Date
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

object Analyze {
  def main(args: Array[String]): Unit = {
    val env = sys.env
    val input = env.getOrElse("DELIVERY","v1-small-42-normal-KUL-clean")
    require(input.matches("[A-Za-z0-9-]+"),"Expected a delivery name")
    val scope = Scope(env.getOrElse("TOP","100").toInt,
      env.getOrElse("EXCLUDE","MY").split(",").map(_.trim.toUpperCase(java.util.Locale.ROOT)).filter(_.nonEmpty).toSet,
      Date.valueOf(env.getOrElse("FROM_DATE","2025-01-01")),Date.valueOf(env.getOrElse("UNTIL_DATE","2025-07-01")),
      env.getOrElse("MIN_SHARED","2").toInt, env.getOrElse("INCLUSIVE","true").toBoolean)
    val spark = RuntimeConfig.session("AeroFlow reports")
    try {
      val source = env.get("LAKE_BATCH") match {
        case None => Paths.get("var","generated",input)
        case Some(id) =>
          require(id.matches("[0-9a-f]{64}"))
          val run = Paths.get("var","lake","batches",input,id)
          require(lake.Bronze.text(run.resolve("status")) == "READY", "Batch is held")
          run.resolve("silver")
      }
      val data = Reports.read(spark,source.toString)
      val reports = Reports.build(data,scope)
      val root = Files.createDirectories(Paths.get("var","reports",input))
      val stage = Files.createTempDirectory(root,".building-")
      val counts = reports.toSeq.sortBy(_._1).map { case (name,df) =>
        val path = stage.resolve(name).toString
        df.write.parquet(path)
        val n = spark.read.parquet(path).count()
        println(s"$name=$n")
        s"$name=$n"
      }
      val manifest = Seq("synthetic=true",s"delivery=$input",s"scope=$scope",s"source=$source") ++ counts
      Files.write(stage.resolve("manifest.txt"),manifest.mkString("", "\n", "\n").getBytes("UTF-8"))
      val target = root.resolve("run-"+stage.getFileName.toString.stripPrefix(".building-"))
      Files.move(stage,target,StandardCopyOption.ATOMIC_MOVE)
      println(s"Reports published locally in $target")
    } finally spark.stop()
  }
}

object PairBenchmark {
  def main(args: Array[String]): Unit = {
    val spark = RuntimeConfig.session("Shared flight benchmark")
    try {
      val m = spark.read.parquet("var/generated/v1-small-42-normal-KUL-clean/passenger_flight_events")
        .select((Analytics.key :+ "traveller").map(col):_*).distinct().cache()
      require(m.count()==10000)
      def baseline = m.as("a").join(m.as("b"),Analytics.key)
        .where(col("a.traveller") < col("b.traveller"))
        .select(col("a.traveller").as("first_id"),col("b.traveller").as("second_id"))
        .groupBy("first_id","second_id").count().where("count >= 2")
      def filtered = Analytics.shared(m,Date.valueOf("2024-01-01"),Date.valueOf("2026-01-01"),2,true)
      def timed(label: String, compute: => DataFrame) = {
        val start = System.nanoTime()
        val rows = compute.collect().toSet
        println(s"$label rows=${rows.size} ms=${(System.nanoTime()-start)/1000000}")
        rows
      }
      for (i <- 0 to 3) {
        val a = if (i%2==0) timed("join",baseline) else timed("roster",filtered)
        val b = if (i%2==0) timed("roster",filtered) else timed("join",baseline)
        require(a == b && a.size == 3247)
      }
    } finally spark.stop()
  }
}
