package aeroflow

import java.sql.Date
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

class CorrectnessSpec extends AnyFunSuite with BeforeAndAfterAll {
  private lazy val spark = RuntimeConfig.session("AeroFlow contracts")

  override def afterAll(): Unit = try spark.stop() finally super.afterAll()
  import spark.implicits._
  import Analytics._
  import MissingFlight._

  test("Java 17 and Spark execute tasks across the requested topology") {
    val sc = spark.sparkContext
    assert(Runtime.version().feature() == 17 && spark.version == "3.5.7")
    val hosts = sc.parallelize(1 to 2, 2).barrier().mapPartitions { _ =>
      org.apache.spark.BarrierTaskContext.get().barrier()
      Iterator(java.net.InetAddress.getLocalHost.getHostName -> Runtime.version().feature())
    }.collect().toSet
    val expected = sys.env.getOrElse("SPARK_MASTER", "local[2]")
    assert(sc.master == expected)
    if (sys.env.contains("AEROFLOW_DRIVER")) {
      assert(!sc.isLocal && hosts.map(_._1) == Set("worker-a", "worker-b"))
      println(s"Execution proof: ${sc.master} $hosts")
    } else println(s"Execution proof: ${sc.master}, hosts=${hosts.size}")
    assert(hosts.forall(_._2 == 17))
    assert(hosts.size == (if (sc.isLocal) 1 else 2))
  }

  test("200 boardings do not determine flight volume") {
    Seq(Seq(100,100), Seq(40,70,90)).foreach { sizes =>
      val schedule = sizes.indices.map(i => flight(i+1))
      val events = schedule.zip(sizes).flatMap { case (f,n) => manifest(f,n) }
      assert(events.size == 200 && events.size/100 == 2)
      val ops = current(schedule.toDS())
      assert(volume(ops).first().getAs[Long]("operated") == sizes.size)
      assert(members(ops, events.toDS()).count() == 200)
    }
  }

  test("late manifest and duplicate event cannot inflate counts or change tie order") {
    val ops = current(Seq(flight(1), flight(2)).toDS())
    val first = manifest(flight(1), 3)
    assert(members(ops, first.toDS()).count() == 3)
    val late = manifest(flight(2), 2)
    val boarded = members(ops, (first ++ late ++ late).reverse.toDS())
    assert(boarded.count() == 5)
    assert(frequent(boarded,1).as[(String,Long)].head() == ("SYN-001",2L))
    assert(volume(ops).first().getAs[Long]("operated") == 2)
  }

  test("cancelled and corrected services keep identity, route changes distinguish legs") {
    val f = flight(1)
    val alt = f.copy(destination="PORT-C")
    val cancel = f.copy(status="CANCELLED",revision=2)
    val ops = current(Seq(cancel,alt,f,cancel).toDS())
    val v = volume(ops).first()
    assert(v.getAs[Long]("scheduled")==2 && v.getAs[Long]("operated")==1 && v.getAs[Long]("cancelled")==1)
    assert(members(ops,manifest(f,2).toDS()).count()==0)
    val fixed = current(Seq(cancel,f.copy(revision=3)).toDS())
    assert(members(fixed,manifest(f,2).toDS()).count()==2)
    intercept[IllegalArgumentException](current(Seq(f,f.copy(status="CANCELLED")).toDS()))
  }

  test("row ordering resolves time ties, repeated arrivals count once, nulls break runs") {
    def leg(id: String, a: String, b: String) = Leg("SYN",id,flight(1).scheduledUtc,a,b)
    val rows = Seq(leg("1","MY","SG"), leg("2","SG","sg"), leg("3","SG"," my "),
      leg("4","MY","ID"),leg("5","ID",null),leg("6","ID","TH"),leg("7","DE","FR"))
    val result = segments((rows.reverse :+ rows.head).toDS(), Set("my"))
      .orderBy("segment").select("legs","countries").as[(Long,Long)].collect().toList
    assert(result == List((2L,1L),(1L,1L),(1L,1L),(1L,1L)))
  }

  test("pair scopes use ordered IDs, distinct flights and an exclusive end date") {
    val flights = (1 to 4).map(flight)
    val events = flights.flatMap(f => manifest(f,3))
    val rows = members(current(flights.toDS()), (events ++ events).toDS())
    def pairs(end: String, inclusive: Boolean) =
      shared(rows, Date.valueOf("2025-01-01"), Date.valueOf(end), 3, inclusive)
    val three = pairs("2025-01-04",true).as[(String,String,Long)].collect()
    assert(three.distinct.length == 3 && three.forall { case (a,b,n) => a < b && n==3 })
    assert(pairs("2025-01-04",false).count()==0)
    assert(pairs("2025-01-05",false).count()==3)
  }

  test("shared flight windows isolate a single day and reject invalid scopes") {
    val flights = (1 to 3).map(flight)
    val rows = members(current(flights.toDS()), flights.flatMap(f => manifest(f, 2)).toDS())
    val start = Date.valueOf("2025-01-02")
    val end = Date.valueOf("2025-01-03")
    val result = shared(rows.union(rows), start, end, 1, inclusive = true)
    assert(result.as[(String, String, Long)].collect().toList == List(("SYN-001", "SYN-002", 1L)))
    intercept[IllegalArgumentException](shared(rows, start, start, 1, inclusive = true))
    intercept[IllegalArgumentException](shared(rows, end, start, 1, inclusive = true))
    intercept[IllegalArgumentException](shared(rows, start, end, 0, inclusive = false))
  }

  test("rankings exclude blank identities and keep a deterministic cutoff after repartition") {
    val f = flight(1)
    val events = manifest(f, 4)
    val invalid = Seq(events.head.copy(traveller = null), events.head.copy(traveller = "  "))
    val rows = members(current(Seq(f).toDS()), (events.reverse ++ invalid ++ events).toDS())
    assert(rows.count() == 4)
    assert(frequent(rows.repartition(3), 2).as[(String, Long)].collect().toList ==
      List(("SYN-001", 1L), ("SYN-002", 1L)))
    intercept[IllegalArgumentException](frequent(rows, 0))
  }

  test("invalid service keys and unknown operation states fail validation") {
    val f = flight(1)
    Seq(f.copy(service = " "), f.copy(origin = null), f.copy(status = "UNKNOWN"),
        f.copy(scheduledUtc = null)).foreach { invalid =>
      intercept[IllegalArgumentException](current(Seq(invalid).toDS()))
    }
  }

  test("January flights in different years retain separate reporting periods") {
    val f = flight(1)
    val next = f.copy(scheduledUtc = java.sql.Timestamp.valueOf("2026-01-01 00:00:00"),
                      status = "SCHEDULED")
    val result = volume(current(Seq(f, next).toDS())).orderBy("month")
      .select("scheduled", "operated").as[(Long, Long)].collect().toList
    assert(result == List((1L, 1L), (1L, 0L)))
  }
}
