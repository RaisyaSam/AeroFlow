package aeroflow.performance

import aeroflow.generator.{Config,Generate}
import aeroflow.ice.Store
import aeroflow.lake.Bronze
import java.nio.file.{Files,Path,Paths}
import org.apache.spark.sql.{DataFrame,Row,SparkSession}
import org.apache.spark.sql.execution.ExplainMode
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import scala.collection.JavaConverters._
import scala.io.Source

object Benchmark {
  import Workloads._
  case class Variant(family: String, name: String, query: () => DataFrame)
  private def inventory(path: Path): (Int,Long) = {
    val stream = Files.walk(path)
    try {
      val data = stream.iterator.asScala.filter(p => p.toString.endsWith(".parquet") || p.toString.endsWith(".csv")).toList
      (data.size,data.map(p => Files.size(p)).sum)
    } finally stream.close()
  }

  def main(args: Array[String]): Unit = {
    val size = sys.env.getOrElse("BENCH_SIZE","medium")
    val runs = sys.env.getOrElse("BENCH_RUNS","3").toInt
    require(runs>=3 && runs<=15 && runs%2==1)
    val config = Config(size,42L,"skewed")
    val spark = Store.open(metrics=true)
    try run(spark,config,runs) finally spark.stop()
  }

  def run(spark: SparkSession, config: Config, runs: Int): Unit = {
    val sc = spark.sparkContext
    val destination = Paths.get(if (sc.isLocal) "var/benchmarks" else "/var/tmp/benchmarks").toAbsolutePath
    val root = Files.createTempDirectory(Files.createDirectories(destination),"run-")
    val report = Files.createDirectory(root.resolve("report"))
    def save(file: String, lines: Seq[String]): Unit = Bronze.put(report.resolve(file),lines.mkString("","\n","\n"))
    def path(name: String) = root.resolve(name).toString
    println(s"Benchmark output $report")
    val ui = sc.uiWebUrl.get
    println(s"Spark UI $ui")
    val settings = Map("files.maxPartitionBytes"->"8388608","shuffle.partitions"->"8","autoBroadcastJoinThreshold"->"-1",
      "adaptive.enabled"->"false","adaptive.skewJoin.enabled"->"true",
      "adaptive.skewJoin.skewedPartitionThresholdInBytes"->"65536",
      "adaptive.skewJoin.skewedPartitionFactor"->"2",
      "adaptive.advisoryPartitionSizeInBytes"->"262144","adaptive.coalescePartitions.enabled"->"false")
    settings.foreach { case (k,v) => spark.conf.set("spark.sql."+k,v) }
    save("environment.txt",Seq(config.id,s"rows=${config.rows} warmups=1 runs=$runs",
      s"spark=${spark.version} master=${sc.master} parallelism=${sc.defaultParallelism}",
      s"java=${sys.props("java.version")} os=${sys.props("os.name")} arch=${sys.props("os.arch")}",
      s"driverProcessors=${Runtime.getRuntime.availableProcessors} maxHeap=${Runtime.getRuntime.maxMemory}",
      "adaptive.enabled=true only for adaptive variant") ++ settings.toSeq.sorted.map(_.productIterator.mkString("=")))
    val tables = Generate.tables(spark,config,8)
    val prepared = tables("passenger_flight_events").selectExpr("eventId","origin","seat",
      "month(scheduledUtc) as period","receivedUtc > departed + interval 24 hours as late","traveller")
      .persist()
    require(prepared.count()==config.rows)
    val schema = prepared.schema
    val arrivals = prepared.filter("late")
    val late = arrivals.count()
    require(late>0 && late<config.rows)
    val profile = prepared.groupBy("origin").count().orderBy(desc("count")).collect()
    require(profile.head.getString(0)=="KUL" && profile.head.getLong(1)>config.rows/2)
    save("profile.txt",profile.map(_.mkString("=")).toSeq :+ s"late=$late")
    prepared.write.parquet(path("flat"))
    prepared.repartition(12,col("period")).write.partitionBy("period").parquet(path("months"))
    prepared.write.csv(path("csv"))
    monthly(prepared.where("not late")).coalesce(1).write.parquet(path("base"))
    arrivals.coalesce(2).write.parquet(path("delta"))
    tables("airports").coalesce(1).write.parquet(path("airports"))
    prepared.unpersist(blocking=true)
    val names = Seq("flat","months","csv","base","delta","airports")
    save("inputs.tsv","source\tfiles\tbytes" +: names.map { name =>
      val (n,b) = inventory(root.resolve(name))
      s"$name\t$n\t$b"
    })
    def parquet(name: String) = spark.read.parquet(path(name))
    val flat = parquet("flat")
    val months = parquet("months")
    val airports = parquet("airports")
    val csv = spark.read.schema(schema).csv(path("csv"))
    val base = parquet("base")
    val delta = parquet("delta")
    def june(df: DataFrame) = monthly(df.where("period=6 and seat>10"))
    // One row per origin and month before ranking, with a stable tie break.
    val byMonth = Window.partitionBy("origin","period")
    val rank = Window.partitionBy("origin").orderBy(desc("passengers"),asc("period"))
    def busiest(counts: DataFrame) = counts.withColumn("rank",row_number().over(rank)).where("rank=1")
    def expanded = flat.withColumn("passengers",count(lit(1)).over(byMonth))
      .select("origin","period","passengers").distinct()
    def grouped = flat.groupBy("origin","period").agg(count(lit(1)).as("passengers"))
    val variants = Seq(Variant("window","expanded",()=>busiest(expanded)),
      Variant("window","grouped",()=>busiest(grouped)),
      Variant("scan","flat",()=>june(flat)),Variant("scan","pruned",()=>june(months)),
      Variant("format","csv",()=>monthly(csv)),Variant("format","parquet",()=>monthly(flat)),
      Variant("refresh","full",()=>monthly(flat)),Variant("refresh","incremental",()=>update(base,delta))) ++
      strategies.map(s => Variant("join",s,()=>country(flat,airports,s)))
    val listener = new TaskLog
    sc.addSparkListener(listener)
    val reference = scala.collection.mutable.Map.empty[String,List[Row]]
    val samples = for (i <- 0 to runs; v <- (if(i%2==0) variants else variants.reverse)) yield {
      val id = s"${v.family}-${v.name}-$i"
      spark.conf.set("spark.sql.adaptive.enabled",v.name=="adaptive")
      sc.setJobGroup(id,id)
      val start = System.nanoTime()
      val df = v.query()
      val rows = df.collect()
      val us = (System.nanoTime()-start)/1000
      sc.clearJobGroup()
      val tasks = listener.take(sc,id)
      val result = rows.toList.sortBy(_.toString)
      require(result.nonEmpty && reference.getOrElseUpdate(v.family,result)==result,s"Results differ for $id")
      if (i==1) {
        val plan = df.queryExecution.explainString(ExplainMode.fromString("formatted"))
        save(v.name+".txt",Seq(plan))
        save(v.name+"-rows.txt",result.map(_.toString))
      }
      save(id+".tsv","stage\tpartition\texecutor\tms\tinputBytes\tinputRows\tshuffleRead\tshuffleWrite\tshuffleRows\tdiskSpill\tmemorySpill" +:
        tasks.map(_.productIterator.mkString("\t")))
      val metrics = Seq(v.family,v.name,i,us,rows.length,tasks.size,tasks.map(_.input).sum,
        tasks.map(_.read).sum,tasks.map(_.written).sum,tasks.map(_.disk).sum,tasks.map(_.memory).sum,
        tasks.map(_.ms).max,tasks.map(_.fetched).max).mkString("\t")
      println("MEASURE "+metrics)
      (v,i,us,metrics)
    }
    require(reference("format")==reference("refresh"), "Monthly totals differ")
    save("runs.tsv","family\tvariant\tround\tus\trows\ttasks\tinputBytes\tshuffleRead\tshuffleWrite\tdiskSpill\tmemorySpill\tmaxTaskMs\tmaxShuffleRows" +: samples.map(_._4))
    save("medians.tsv","family\tvariant\tmedianUs" +: variants.map { v =>
      val times = samples.collect { case (x,i,t,_) if x==v && i>0 => t }
      s"${v.family}\t${v.name}\t${median(times)}"
    })
    spark.conf.set("spark.sql.adaptive.enabled",false)
    val scratch = "bench_"+java.util.UUID.randomUUID().toString.replace("-","")
    val target = "af.aviation."+scratch
    flat.writeTo(target).using("iceberg").tableProperty("write.distribution-mode","none").create()
    try {
      def files = spark.table(target+".files").count()
      val before = files
      compact(spark,scratch)
      val after = files
      val actual = spark.table(target)
      require(after<before && actual.exceptAll(flat).isEmpty && flat.exceptAll(actual).isEmpty)
      save("compaction.txt",Seq(s"before=$before after=$after differences=0"))
    } finally spark.sql(s"DROP TABLE $target PURGE")
    val stream = Source.fromURL(s"$ui/api/v1/applications/${sc.applicationId}/stages","UTF-8")
    try save("ui-stages.json",Seq(stream.mkString)) finally stream.close()
    save("SUCCESS",Seq("All comparisons passed"))
    println("Verified "+report)
  }
}
