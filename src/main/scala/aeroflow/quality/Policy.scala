package aeroflow.quality

import aeroflow.generator.Config
import aeroflow.lake.Batch

// Thresholds may tighten publication, but never bypass row integrity checks.
case class Policy(minPercent: Int = 90, lateHours: Int = 24, maxLatePercent: Int = 100,
                  maxDuplicates: Long = Long.MaxValue) {
  require(minPercent >= 1 && minPercent <= 100 && lateHours >= 1 && lateHours <= 8760 &&
    maxLatePercent >= 0 && maxLatePercent <= 100 && maxDuplicates >= 0, "Invalid quality thresholds")

  def validate(batch: Batch): Unit = {
    val expected = Config(size = batch.delivery.split("-")(1)).rows
    val required = batch.rows.filterNot(x => Set("flight_delays","cancellations")(x._1))
    required.foreach { case (name,n) => require(n > 0,s"EMPTY_SOURCE $name") }
    Seq("bookings","passenger_flight_events").foreach { name =>
      val n = batch.rows(name)
      require(n * 100 >= expected * minPercent,s"VOLUME_DROP $name rows=$n expected=$expected")
    }
  }

  def breaches(events: Long, late: Long, duplicates: Long): Seq[String] =
    Seq("LATE_LIMIT" -> (late * 100 > events * maxLatePercent),
        "DUPLICATE_LIMIT" -> (duplicates > maxDuplicates)).collect { case (name,true) => name }
}

object Policy {
  def from(env: Map[String,String]): Policy = Policy(
    env.getOrElse("DQ_MIN_PERCENT","90").toInt,env.getOrElse("DQ_LATE_HOURS","24").toInt,
    env.getOrElse("DQ_MAX_LATE_PERCENT","100").toInt,
    env.getOrElse("DQ_MAX_DUPLICATES",Long.MaxValue.toString).toLong)
}
