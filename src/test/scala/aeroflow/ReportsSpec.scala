package aeroflow

import java.sql.Timestamp
import org.apache.spark.sql.functions._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

class ReportsSpec extends AnyFunSuite with BeforeAndAfterAll {
  private lazy val spark = RuntimeConfig.session("Parquet report contracts")
  override def afterAll(): Unit = try spark.stop() finally super.afterAll()
  import spark.implicits._

  test("growth compares exact calendar months and keeps missing or zero baselines null") {
    def op(date: String, status: String = "OPERATED") =
      MissingFlight.flight(1).copy(scheduledUtc=Timestamp.valueOf(date+" 00:00:00"),status=status)
    val df = Seq(op("2024-01-01"),op("2024-12-01","CANCELLED"),
      op("2025-01-01"),op("2025-01-02"),op("2025-02-01"),op("2025-04-01")).toDF()
    val result = Reports.volume(df).filter("dimension='network:all'").orderBy("month").collect()
    assert(result(2).getAs[Double]("yoyPct")==100.0 && result(2).getAs[Any]("momPct")==null)
    assert(result(3).getAs[Double]("momPct")== -50.0)
    assert(result(4).getAs[Any]("momPrior")==null)
  }

  test("ordered transfers distinguish short gaps, stopovers and excluded returns") {
    def row(id: String, origin: String, dest: String, dep: String, arr: String) =
      ("SYN",id,origin,dest,Timestamp.valueOf("2025-01-01 "+dep+":00"),
        Timestamp.valueOf("2025-01-01 "+arr+":00"))
    val legs = Seq(row("1","KUL","SIN","01:00","02:00"),row("2","SIN","BKK","02:45","05:00"),
      row("3","BKK","SIN","12:00","14:00"),row("4","SIN","KUL","14:15","15:30"))
      .reverse.toDF("traveller","occurrence","origin","destination","departed","arrived")
    val enriched = Reports.enrich(legs,generator.Network.airports.toDF())
    val result = enriched.orderBy("departed").collect()
    assert(result.map(_.getAs[Boolean]("connection")).toList==List(false,true,false,false))
    assert(result.last.getAs[Boolean]("broken"))
    assert(math.abs(result.head.getAs[Double]("km")-297)<3)
    val run = Analytics.segmentRows(enriched,Set(" my ")).first()
    assert(run.getAs[Long]("legs")==3 && run.getAs[Long]("countries")==2)
    assert(run.getAs[Seq[String]]("destinations")==Seq("SIN","BKK","SIN"))
  }

  test("all reports reconcile across actual Parquet inputs despite duplicate bookings and boardings") {
    val root = if (spark.sparkContext.isLocal) "var/generated/v1-small-42-normal-KUL-clean" else "/opt/spark/fixture"
    val data = Reports.read(spark,root)
    val duplicated = data.map { case (name,df) =>
      name -> (if (Set("bookings","passenger_flight_events")(name)) df.unionByName(df.limit(3)) else df)
    }
    val reports = Reports.build(duplicated,Scope(top=10))
    val network = reports("volume").where("dimension='network:all'")
      .agg(sum("scheduled"),sum("operated"),sum("cancelled")).first()
    assert(network.toSeq == Seq(59L,57L,2L))
    val profiles = reports("passengers").agg(count(lit(1)),sum("flights"),sum("connections"),min("distanceKm")).first()
    assert(profiles.toSeq.take(3)==Seq(9741L,10000L,259L) && profiles.getDouble(3)>0)
    val leaders = reports("top").collect()
    assert(leaders.length==10 && leaders.forall(_.getLong(1)==2))
    val ids = leaders.map(_.getString(0)).toList
    assert(ids == ids.sorted)
    assert(reports("segments").count()==7966)
    assert(reports("longest").filter("longestRun=0").count()==1775)
    assert(reports("pair_cost").agg(sum("candidates")).first().getLong(0)==962700L)
    for ((name,n) <- Seq("pairs_all"->3247L,"pairs_window"->1638L)) {
      val totals = reports(name).agg(count(lit(1)),count(when($"first_id" < $"second_id" && $"count"===2,1))).first()
      assert(totals.toSeq==Seq(n,n))
    }
  }

  test("skew strategies preserve counts and seat totals across shared countries and cold origins") {
    val ports = Seq(("KUL","MY"),("JHB","MY"),("SIN","SG")).toDF("code","country")
    val events = (1 to 100).map(i => (i.toLong, if(i<99) "KUL" else if(i==99) "JHB" else "SIN",i))
      .toDF("eventId","origin","seat")
    performance.Workloads.strategies.foreach { strategy =>
      val result = performance.Workloads.country(events,ports,strategy).collect().map(_.toSeq).toList
      assert(result.size==2 && result.toSet==Set(Seq("MY",99L,4950L),Seq("SG",1L,100L)),strategy)
    }
  }

  test("append-only monthly rollups retain earlier groups and handle empty deltas") {
    import performance.Workloads._
    val base = Seq((1,"KUL",1),(2,"SIN",4)).toDF("period","origin","seat")
    val delta = Seq((1,"KUL",2),(2,"KUL",1)).toDF("period","origin","seat")
    Seq(delta,delta.limit(0)).foreach { d =>
      assert(update(monthly(base),d).orderBy("period","origin").collect().toList ==
        monthly(base.union(d)).orderBy("period","origin").collect().toList)
    }
    assert(median(Seq(1000L,2L,3L))==3L)
    intercept[IllegalArgumentException](median(Seq.empty))
  }
}
