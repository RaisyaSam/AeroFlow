package aeroflow.lake

import aeroflow.quality.Policy

import aeroflow.RuntimeConfig
import java.nio.file.{Files,Path,Paths}
import org.apache.spark.sql.SparkSession
import scala.collection.JavaConverters._

object Pipeline {
  val default = "v1-small-42-normal-KUL-clean"
  def run(spark: SparkSession, source: Path, root: Path, ingestOnly: Boolean=false,
          policy: Policy=Policy(), beforeCommit: Path => Unit = _ => ()): Path = {
    Files.createDirectories(root)
    def record(state: String, detail: String): Unit = {
      val line = Seq(java.time.Instant.now.toString,source.toString,state,policy.toString,
        detail.replaceAll("[\\r\\n\\t]"," ")).mkString("\t")+"\n"
      Files.write(root.resolve("attempts.tsv"),line.getBytes(java.nio.charset.StandardCharsets.UTF_8),
        java.nio.file.StandardOpenOption.CREATE,java.nio.file.StandardOpenOption.APPEND)
    }
    record("START","")
    try {
      val result = process(spark,source,root,ingestOnly,policy,beforeCommit)
      record(if (ingestOnly) "INGESTED" else Bronze.text(result.resolve("status")),result.toString)
      result
    } catch {
      case scala.util.control.NonFatal(e) =>
        record("FAILED",e.toString)
        throw e
    }
  }

  private def process(spark: SparkSession,source: Path,root: Path,ingestOnly: Boolean,
                      policy: Policy,beforeCommit: Path => Unit): Path = {
    val batch = Bronze.ingest(spark,source,root)
    println(s"Bronze ${batch.delivery} ${batch.id}")
    if (ingestOnly) return batch.path
    policy.validate(batch)
    val parent = Files.createDirectories(root.resolve("batches").resolve(batch.delivery))
    val dest = parent.resolve(batch.id)
    if (Files.exists(dest.resolve("status"))) {
      val config = dest.resolve("policy")
      val saved = if (Files.exists(config)) Bronze.text(config) else Policy().toString
      require(saved == policy.toString,"Policy changed. Use a separate LAKE_ROOT for a new evaluation.")
      println("Reused committed batch")
      return dest
    }
    val dirs = Files.list(parent)
    val published = try dirs.iterator.asScala.filter(p => !p.getFileName.toString.startsWith(".") &&
      Files.exists(p.resolve("gold"))).toVector finally dirs.close()
    val previous = published.sortBy(p => java.time.Instant.parse(Bronze.text(p.resolve("ingested")))).lastOption
    previous.foreach(p => require(java.time.Instant.parse(batch.ingested)
      .isAfter(java.time.Instant.parse(Bronze.text(p.resolve("ingested")))), "Out-of-order dimension snapshot"))
    val stage = Files.createTempDirectory(parent,".transform-")
    val silver = Silver.process(spark,batch,stage,policy)
    val ready = Gold.publish(silver,batch,stage,previous,policy)
    Bronze.put(stage.resolve("policy"),policy.toString)
    Bronze.put(stage.resolve("status"),if (ready) "READY" else "HELD")
    Bronze.put(stage.resolve("ingested"),batch.ingested)
    beforeCommit(stage)
    Bronze.commit(stage,dest)
    dest
  }

  def main(args: Array[String]): Unit = {
    val delivery = sys.env.getOrElse("DELIVERY",default)
    require(delivery.matches("v1-[A-Za-z0-9-]+"))
    val spark = RuntimeConfig.session("AeroFlow medallion")
    try {
      val root = Paths.get(sys.env.getOrElse("LAKE_ROOT","var/lake")).toAbsolutePath
      val source = sys.env.get("REPLAY_BATCH") match {
        case None => Paths.get("var","generated",delivery)
        case Some(id) =>
          require(id.matches("[0-9a-f]{64}"))
          root.resolve("bronze").resolve(delivery).resolve(id)
      }
      if (Files.exists(source.resolve("manifest.txt")))
        require(Bronze.text(source.resolve("manifest.txt")).split("\n").contains("config="+delivery))
      val only = args.contains("ingest")
      val result = run(spark,source,root,only,Policy.from(sys.env))
      if (!only) {
        val status = Bronze.text(result.resolve("status"))
        println(s"$status $result")
        require(status=="READY" || (args.contains("expect-held") && status=="HELD"),"Batch held. Inspect quarantine and checks.txt")
        if (args.contains("expect-held")) require(status=="HELD")
      }
    } finally spark.stop()
  }
}
