package aeroflow.ice

import java.nio.file.Files
import scala.collection.JavaConverters._

/** Runs in a fresh JVM after Recovery, using its final recorded head as the oracle. */
object RestartCheck {
  def main(args: Array[String]): Unit = {
    val log = Files.readAllLines(Store.home.resolve("audit.tsv")).asScala
      .map(_.split("\t")).filter(r => r.length==6 && r(1).startsWith("demo_"))
    val checkpoint = log.last
    require(checkpoint(2)=="old_delivery" && checkpoint(3)=="NO_CHANGE", "Run the recovery drill first")
    val spark = Store.session()
    try {
      val t = new JourneyTable(spark,checkpoint(1))
      require(t.current==checkpoint(5).toLong, "Published snapshot changed across restart")
      val original = log.find(r => r(1)==checkpoint(1) && r(3)=="INITIAL").get
      require(t.at(original(5).toLong).count()==60)
      require(t.rows.count()==120 && t.rows.where("review='CORRECTED'").count()==1)
      println(s"Reopened ${t.name} at ${t.current} with 120 events, including one correction")
    } finally spark.stop()
  }
}
