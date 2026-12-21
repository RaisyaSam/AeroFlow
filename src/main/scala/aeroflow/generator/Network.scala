package aeroflow.generator

import java.sql.Timestamp
import java.time.{LocalDate, ZoneId}
import scala.util.Random

case class Airport(code: String, city: String, country: String, zone: String)
case class Equipment(aircraft: String, seats: Int)
case class Flight(occurrence: String, carrier: String, service: String, origin: String,
  destination: String, scheduledUtc: Timestamp, plannedArrival: Timestamp, aircraft: String,
  status: String, revision: Long, departed: Option[Timestamp], arrived: Option[Timestamp],
  delayMinutes: Int, load: Int, firstEvent: Long, connections: Int, late: Boolean)

case class Config(size: String = "small", seed: Long = 42L, scenario: String = "normal",
                  hub: String = "KUL", faults: Boolean = false) {
  val rows = Map("small" -> 10000L, "medium" -> 1000000L, "large" -> 10000000L)
    .getOrElse(size, throw new IllegalArgumentException("size must be small, medium or large"))
  require(Set("normal", "skewed")(scenario), "scenario must be normal or skewed")
  require(Network.regional.contains(hub), "hub must be KUL, SIN, BKK or CGK")
  val id = s"v1-$size-$seed-$scenario-$hub-" + (if (faults) "faults" else "clean")
}

object Network {
  val airports = Vector(
    Airport("KUL","Kuala Lumpur","MY","Asia/Kuala_Lumpur"),
    Airport("SIN","Singapore","SG","Asia/Singapore"),
    Airport("BKK","Bangkok","TH","Asia/Bangkok"),
    Airport("CGK","Jakarta","ID","Asia/Jakarta"),
    Airport("HND","Tokyo","JP","Asia/Tokyo"),
    Airport("ICN","Seoul","KR","Asia/Seoul"),
    Airport("LHR","London","GB","Europe/London"),
    Airport("DXB","Dubai","AE","Asia/Dubai"),
    Airport("SYD","Sydney","AU","Australia/Sydney"))
  val regional = airports.take(4).map(_.code)
  val equipment = Vector(Equipment("SIM-N",180), Equipment("SIM-W",290))
  val carriers = Vector("SIM-A", "SIM-B", "SIM-C")
  private val zones = airports.map(a => a.code -> ZoneId.of(a.zone)).toMap
  private val minutes = Map("HND" -> 420, "ICN" -> 395, "LHR" -> 810, "DXB" -> 435, "SYD" -> 485)
  private val domestic = Map("KUL-SIN" -> 65, "BKK-KUL" -> 135, "CGK-KUL" -> 130,
    "BKK-SIN" -> 150, "CGK-SIN" -> 110, "BKK-CGK" -> 215)
  def duration(a: String, b: String): Int =
    minutes.get(a).orElse(minutes.get(b)).getOrElse(domestic(List(a,b).sorted.mkString("-")))

  // Randomness is local to a logical block, never a Spark partition or task attempt.
  def block(c: Config, index: Long): Vector[Flight] = {
    val random = new Random(c.seed + index * 0x9e3779b97f4a7c15L)
    def pick(xs: Vector[String]) = xs(random.nextInt(xs.size))
    def chance(p: Int) = random.nextInt(100) < p
    def seasonal(d: LocalDate) = Set(6, 12)(d.getMonthValue)
    def weekend(d: LocalDate) = d.getDayOfWeek.getValue >= 6
    def demand(d: LocalDate) = (if (seasonal(d)) 12 else 0) + (if (weekend(d)) 8 else 0)
    def day(): LocalDate = {
      var d = LocalDate.ofYearDay(2025, random.nextInt(365)+1)
      while (!chance(50 + 2*demand(d))) d = LocalDate.ofYearDay(2025, random.nextInt(365)+1)
      d
    }
    val base = index * 1000
    val inbound = pick(regional.filterNot(_ == c.hub))
    val output = Vector.newBuilder[Flight]
    var remaining = 1000
    var slot = 0
    var transfer = 0L
    var firstLoad = 0
    val extra = index % 5 == 0
    while (remaining > 0 || (extra && slot == 2)) {
      val cancelled = extra && slot == 2
      val origin = if (slot == 0) inbound
        else if (slot == 1 || c.scenario == "skewed" || chance(20)) c.hub
        else pick(regional)
      val choices = (regional ++ regional ++ airports.map(_.code))
        .filterNot(x => x == origin || (slot == 1 && x == inbound))
      val destination = if (slot == 0) c.hub else pick(choices)
      val durationMin = duration(origin, destination)
      val plane = equipment(if (durationMin > 300) 1 else 0)
      val hour = if (chance(65)) 7 + random.nextInt(3) + (if (chance(50)) 10 else 0)
                 else 6 + random.nextInt(17)
      val zone = zones(origin)
      val t = if (slot == 1) transfer else
        day().atTime(hour, 5*random.nextInt(12)).atZone(zone).toEpochSecond
      val local = java.time.Instant.ofEpochSecond(t).atZone(zone)
      val peak = Set(7,8,9,17,18,19)(local.getHour)
      val pct = math.min(98, 61 + random.nextInt(23) + demand(local.toLocalDate) + (if (peak) 5 else 0))
      val target = plane.seats * pct / 100
      val count = if (cancelled) 0 else if (remaining <= plane.seats) remaining
        else math.min(target, remaining - 85)
      val delay = if (!cancelled && (slot == 0 || chance(if (peak) 31 else 16)))
        5 + random.nextInt(if (chance(8)) 180 else 40) else 0
      val arrival = t + (durationMin + delay)*60L
      if (slot == 0) {
        firstLoad = count
        transfer = arrival + (100 + random.nextInt(121))*60L
      }
      def stamp(sec: Long) = new Timestamp(sec * 1000L)
      val code = s"$index-$slot"
      output += Flight("F-"+code, carriers((index % carriers.size).toInt), "S-"+code,
        origin, destination, stamp(t), stamp(t + durationMin*60L), plane.aircraft,
        if (cancelled) "CANCELLED" else "OPERATED", 1L,
        if (cancelled) None else Some(stamp(t+delay*60L)),
        if (cancelled) None else Some(stamp(arrival)), delay, count, base + 1000 - remaining,
        if (slot == 1) math.min(count, firstLoad)/5 else 0, slot == 0 && index % 4 == 0)
      remaining -= count
      slot += 1
    }
    output.result()
  }
}
