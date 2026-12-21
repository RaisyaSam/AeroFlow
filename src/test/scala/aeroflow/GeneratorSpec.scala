package aeroflow

import aeroflow.generator._
import org.apache.spark.sql.functions._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

class GeneratorSpec extends AnyFunSuite with BeforeAndAfterAll {
  private lazy val spark = RuntimeConfig.session("Synthetic contracts")
  override def afterAll(): Unit = try spark.stop() finally super.afterAll()

  test("preset boundaries and invalid settings") {
    assert(Seq("small","medium","large").map(s => Config(size=s).rows) ==
      Seq(10000L,1000000L,10000000L))
    intercept[IllegalArgumentException](Config(size="tiny"))
    intercept[IllegalArgumentException](Config(hub="UNKNOWN"))
    intercept[IllegalArgumentException](Config(scenario="other"))
  }

  test("every block respects capacity, references, transfer windows and cancellation state") {
    val capacities = Network.equipment.map(e => e.aircraft -> e.seats).toMap
    val ports = Network.airports.map(_.code).toSet
    for (hub <- Network.regional; seed <- Seq(0L,42L,-7L); index <- 0L until 30L) {
      val config = Config(hub=hub, seed=seed)
      val flights = Network.block(config,index)
      assert(flights.map(_.load).sum == 1000)
      assert(flights.map(_.occurrence).distinct.size == flights.size)
      val first = flights.head
      val next = flights(1)
      assert(first.destination == hub && next.origin == hub)
      assert(next.connections > 0 && next.connections <= first.load)
      assert(next.departed.get.getTime - first.arrived.get.getTime >= 100*60000L)
      flights.foreach { f =>
        assert(ports(f.origin) && ports(f.destination) && f.origin != f.destination)
        assert(Network.carriers.contains(f.carrier))
        assert(f.load >= 0 && f.load <= capacities(f.aircraft))
        assert(f.scheduledUtc.before(f.plannedArrival))
        if (f.status == "CANCELLED") assert(f.load == 0 && f.departed.isEmpty && f.arrived.isEmpty)
        else {
          assert(f.load > 0 && f.departed.get.before(f.arrived.get))
          assert(f.departed.get.getTime == f.scheduledUtc.getTime + f.delayMinutes*60000L)
        }
      }
    }
  }

  test("seed and hub control traffic independently of partitioning") {
    val normal = Config()
    assert(Network.block(normal, 0) != Network.block(normal.copy(seed=43), 0))
    for (hub <- Network.regional) {
      def traffic(mode: String) = (0 until 10).flatMap(i =>
        Network.block(Config(hub=hub,scenario=mode), i)).filter(_.origin == hub).map(_.load).sum
      assert(traffic("normal") < 6500 && traffic("skewed") > 8000)
    }
    def events(n: Int) = Generate.tables(spark, normal, n)("passenger_flight_events")
    val left = events(2)
    val right = events(5)
    assert(left.exceptAll(right).unionByName(right.exceptAll(left)).take(1).isEmpty)
  }

  test("synthetic bookings and passenger events reconcile with all operated seats") {
    val data = Generate.tables(spark, Config(), 3)
    assert(data.size == 11)
    val events = data("passenger_flight_events")
    val joined = events.join(data("bookings"),Seq("booking","traveller","occurrence","seat"))
      .join(data("passenger_profiles"),Seq("traveller"))
      .join(data("flight_occurrences").where("status = 'OPERATED'").select("occurrence","load"),Seq("occurrence"))
    val record = joined.agg(count(lit(1)),countDistinct("eventId"),
      countDistinct("occurrence","seat"),count(when(expr("connecting"),1)),
      count(when(expr("receivedUtc > departed + interval 1 day"),1)),
      count(when(expr("bookedUtc >= boardedUtc OR boardedUtc >= departed OR seat > load"),1))).first()
    assert(record.toSeq.take(3) == Seq.fill(3)(10000L))
    assert(record.getLong(3)>0 && record.getLong(4)>0 && record.getLong(5)==0)
  }

  test("faults add exactly one duplicate, orphan and post-departure boarding") {
    val events = Generate.tables(spark, Config(faults=true), 2)("passenger_flight_events")
    val result = events.agg(count(lit(1)), countDistinct("eventId"),
      count(when(col("occurrence")==="UNKNOWN",1)), count(when(col("boardedUtc")>col("departed"),1))).first()
    assert(result.toSeq == Seq(10001L,10000L,1L,1L))
  }
}
