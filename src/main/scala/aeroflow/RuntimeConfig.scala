package aeroflow

import org.apache.spark.sql.SparkSession

object RuntimeConfig {
  def session(name: String): SparkSession = {
    val builder = SparkSession.builder().appName(name)
      .master(sys.env.getOrElse("SPARK_MASTER", "local[2]"))
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.shuffle.partitions", sys.env.getOrElse("SPARK_PARTITIONS", "4"))
      .config("spark.sql.debug.maxToStringFields", "100")
      .config("spark.ui.enabled", "false")
    sys.env.get("AEROFLOW_DRIVER").foreach { host =>
      builder.config("spark.driver.host", host)
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.executor.memory", "512m")
        .config("spark.executor.cores", "1")
        .config("spark.cores.max", "2")
        .config("spark.scheduler.minRegisteredResourcesRatio", "1.0")
    }
    builder.getOrCreate()
  }
}
