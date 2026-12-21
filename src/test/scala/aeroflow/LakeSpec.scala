package aeroflow

import aeroflow.lake._
import java.nio.file.{Files,Paths}
import java.sql.Timestamp
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.StructType
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

class LakeSpec extends AnyFunSuite with BeforeAndAfterAll {
  private lazy val spark = RuntimeConfig.session("Medallion integration")
  override def afterAll(): Unit = try spark.stop() finally super.afterAll()
  import spark.implicits._

  test("schema drift fails before implicit conversion") {
    val expected = Contracts.schemas("aircraft")
    Contracts.check("aircraft",expected)
    intercept[IllegalArgumentException](Contracts.check("aircraft",StructType.fromDDL("aircraft STRING, seats STRING")))
    intercept[IllegalArgumentException](Contracts.check("aircraft",StructType.fromDDL("aircraft STRING")))
  }

  test("type 2 snapshots preserve unchanged members and close changed and removed versions") {
    val start = Timestamp.valueOf("2025-01-01 00:00:00")
    val end = Timestamp.valueOf("2025-02-01 00:00:00")
    val old = Seq(("SYN-1","A"),("SYN-2","B"),("SYN-3","B")).toDF("traveller","tier")
    val next = Seq(("SYN-1","B"),("SYN-2","B"),("SYN-4","A")).toDF("traveller","tier")
    val result = Gold.history(next,Some(Gold.history(old,None,start)),end).collect()
      .map(r => (r.getString(0),r.getString(1),r.getTimestamp(2),Option(r.getTimestamp(3))))
    assert(result.length==5)
    assert(result.toSet == Set(("SYN-1","A",start,Some(end)),("SYN-1","B",end,None),
      ("SYN-2","B",start,None),("SYN-3","B",start,Some(end)),("SYN-4","A",end,None)))
  }

  test("write and replay the complete Parquet lake with reconciled facts and UTC plus local times") {
    val local = spark.sparkContext.isLocal
    val source = Paths.get(if (local) "var/generated/"+Pipeline.default else "/opt/spark/fixture")
    val base = if (local) Paths.get("var","lake-tests").toAbsolutePath else Paths.get("/var/tmp")
    val root = Files.createTempDirectory(Files.createDirectories(base),"test-")
    val path = Pipeline.run(spark,source,root)
    assert(Bronze.text(path.resolve("status"))=="READY")
    def read(name: String) = spark.read.parquet(path.resolve(name).toString)
    val audit = root.resolve("bronze").resolve(Pipeline.default).resolve(path.getFileName)
    val before = Bronze.checksum(audit.resolve("files.tsv"))
    assert(Pipeline.run(spark,audit,root)==path)
    assert(Bronze.checksum(audit.resolve("files.tsv"))==before)
    assert(read("quarantine").count()==0)
    assert(read("quality").where("inputRows <> accepted OR rejected <> 0").count()==0)
    val inputs = Reports.read(spark,path.resolve("silver").toString)
    val projection = inputs("flight_occurrences").join(inputs("aircraft"),Seq("aircraft"))
    assert(projection.where("load > seats").count()==0)
    val facts = read("gold/fact_flight_operations")
    assert(facts.count()==59)
    assert(facts.where("origin='KUL' AND cast(localDeparture as timestamp) = scheduledUtc + interval 8 hours").count()>0)
    val legs = read("gold/fact_passenger_journeys")
    val summary = legs.agg(count(lit(1)),countDistinct("eventId"),sum($"late".cast("int"))).first()
    assert(summary.getLong(0)==10000 && summary.getLong(1)==10000 && summary.getLong(2)>0)
    assert(legs.join(read("gold/dim_passenger"),Seq("traveller","validFrom"),"left_anti").count()==0)
    val totals = read("gold/agg_route_performance").agg(sum("scheduled"),sum("operated"),sum("cancelled"),sum("passengers")).first()
    assert(totals.toSeq == Seq(59L,57L,2L,10000L))
    assert(read("gold/agg_monthly_passenger_demand").agg(sum("boardings")).first().getLong(0)==10000)
    val copied = audit.resolve("manifest.txt")
    Bronze.put(copied,"test-only corruption")
    intercept[IllegalArgumentException](Bronze.ingest(spark,source,root))
  }
}
