package aeroflow

import java.sql.Timestamp

object MissingFlight {
  def flight(day: Int): Operation = Operation("SIM", "07", "PORT-A", "PORT-B",
    Timestamp.valueOf(f"2025-01-$day%02d 08:00:00"), "OPERATED", 1L)

  def manifest(op: Operation, seats: Int): Seq[Boarding] = (1 to seats).map { i =>
    Boarding(f"SYN-$i%03d", op.carrier, op.service, op.origin, op.destination, op.scheduledUtc)
  }

  def main(args: Array[String]): Unit = {
    val spark = RuntimeConfig.session("The Missing Flight")
    import spark.implicits._
    try {
      spark.sparkContext.setLogLevel("WARN")
      println("Case | Rows | Rows / 100 | Operated")
      for ((name, loads) <- Seq("A" -> Seq(100,100), "B" -> Seq(40,70,90))) {
        val flights = loads.indices.map(i => flight(i+1))
        val ops = Analytics.current(flights.toDS())
        val events = flights.zip(loads).flatMap { case (op, n) => manifest(op,n) }
        val total = Analytics.members(ops, events.toDS()).count()
        val actual = Analytics.volume(ops).first().getAs[Long]("operated")
        println(s"$name    | $total  | ${total/100}          | $actual")
        require(total == 200 && actual == loads.size)
      }
    } finally spark.stop()
  }
}
