package aeroflow

import aeroflow.lake.{Bronze,Pipeline}
import aeroflow.quality.{Incident,Policy}
import java.nio.file.{Files,Paths}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import scala.collection.JavaConverters._

class QualitySpec extends AnyFunSuite with BeforeAndAfterAll {
  private lazy val spark = RuntimeConfig.session("Quality and recovery")
  override def afterAll(): Unit = try spark.stop() finally super.afterAll()
  private lazy val local = spark.sparkContext.isLocal
  private lazy val source = Paths.get(if (local) "var/generated/"+Pipeline.default else "/opt/spark/fixture")
  private lazy val base = if (local) Paths.get("var","quality-tests").toAbsolutePath else Paths.get("/var/tmp")

  test("limits include exact boundaries and reject invalid configurations") {
    val policy = Policy.from(Map("DQ_MAX_LATE_PERCENT"->"5","DQ_MAX_DUPLICATES"->"2"))
    assert(policy.breaches(100,5,2).isEmpty)
    assert(policy.breaches(100,6,3)==Seq("LATE_LIMIT","DUPLICATE_LIMIT"))
    intercept[IllegalArgumentException](Policy(minPercent=0))
    intercept[IllegalArgumentException](Policy(lateHours=0))
    intercept[IllegalArgumentException](Policy(maxLatePercent=101))
    intercept[IllegalArgumentException](Policy(maxDuplicates= -1))
  }

  Incident.scenarios.toVector.sorted.foreach { scenario =>
    test(s"$scenario blocks Gold, preserves evidence and recovers idempotently") {
      val root = Files.createTempDirectory(Files.createDirectories(base),scenario+"-")
      Incident.simulate(spark,source,root,scenario)
      val audit = root.resolve("attempts.tsv")
      val before = Bronze.text(audit)
      val held = Files.exists(root.resolve("held"))
      assert(before.contains(if (held) "\tHELD\t" else "\tFAILED\t"))
      val parent = root.resolve("batches").resolve(Pipeline.default)
      def visible = {
        val dirs = Files.list(parent)
        try dirs.iterator.asScala.filter(_.getFileName.toString.matches("[a-f0-9]{64}")).toList
        finally dirs.close()
      }
      if (Files.exists(parent)) assert(visible.forall(p => !Files.exists(p.resolve("gold"))))
      if (scenario=="late") {
        intercept[IllegalArgumentException](Pipeline.run(spark,root.resolve("incoming"),root))
      }
      Incident.recover(spark,source,root)
      assert(Bronze.text(audit).startsWith(before))
      if (held) assert(Bronze.text(Paths.get(Bronze.text(root.resolve("held"))).resolve("status"))=="HELD")
      if (scenario!="late") assert(visible.count(p => Files.exists(p.resolve("gold")))==1)
    }
  }
}
