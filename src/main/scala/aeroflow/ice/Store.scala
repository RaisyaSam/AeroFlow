package aeroflow.ice

import java.net.URI
import java.nio.file.{Files, Paths}
import org.apache.spark.sql.SparkSession
import software.amazon.awssdk.auth.credentials.EnvironmentVariableCredentialsProvider
import software.amazon.awssdk.regions.Region
import software.amazon.awssdk.services.s3.S3Client
import software.amazon.awssdk.services.s3.model.{CreateBucketRequest, HeadBucketRequest, S3Exception}

object Store {
  val distributed = sys.env.contains("AEROFLOW_DRIVER")
  val endpoint = if (distributed) "http://minio:9000" else "http://127.0.0.1:19000"
  val bucket = if (distributed) "aeroflow-cluster" else "aeroflow-local"
  val home = Paths.get(if (distributed) "/var/tmp/ice" else "var/ice").toAbsolutePath

  def session(): SparkSession = open(false)

  def open(metrics: Boolean): SparkSession = {
    require(sys.env.get("AWS_ACCESS_KEY_ID").contains("aeroflow") &&
      sys.env.get("AWS_SECRET_ACCESS_KEY")==sys.env.get("MINIO_ROOT_PASSWORD") &&
      sys.env.contains("MINIO_ROOT_PASSWORD"),"Start the local store with make storage")
    Files.createDirectories(home)
    val client = S3Client.builder().region(Region.US_EAST_1)
      .credentialsProvider(EnvironmentVariableCredentialsProvider.create())
      .endpointOverride(URI.create(endpoint)).forcePathStyle(true).build()
    try {
      try client.headBucket(HeadBucketRequest.builder().bucket(bucket).build())
      catch {
        case e: S3Exception if e.statusCode()==404 =>
          client.createBucket(CreateBucketRequest.builder().bucket(bucket).build())
      }
    } finally client.close()
    Class.forName("org.h2.Driver")
    val b = SparkSession.builder().appName("AeroFlow Iceberg")
      .master(sys.env.getOrElse("SPARK_MASTER","local[2]"))
      .config("spark.sql.session.timeZone","UTC")
      .config("spark.sql.shuffle.partitions","4")
      .config("spark.sql.debug.maxToStringFields","100")
      .config("spark.ui.enabled",metrics.toString)
      .config("spark.ui.port","0")
      .config("spark.sql.extensions","org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
      .config("spark.sql.catalog.af","org.apache.iceberg.spark.SparkCatalog")
    sys.env.get("AEROFLOW_DRIVER").foreach { host =>
      b.config("spark.driver.host",host).config("spark.driver.bindAddress","0.0.0.0")
       .config("spark.executor.memory","512m").config("spark.executor.cores","1").config("spark.cores.max","2")
       .config("spark.scheduler.minRegisteredResourcesRatio","1.0")
    }
    Map("catalog-impl" -> "org.apache.iceberg.jdbc.JdbcCatalog",
        "uri" -> ("jdbc:h2:file:" + home.resolve("catalog_v1").toString + ";DATABASE_TO_LOWER=TRUE;WRITE_DELAY=0"),
        "jdbc.schema-version" -> "V1", "cache-enabled" -> "false",
        "warehouse" -> s"s3://$bucket/warehouse", "io-impl" -> "org.apache.iceberg.aws.s3.S3FileIO",
        "s3.endpoint" -> endpoint, "s3.path-style-access" -> "true", "client.region" -> "us-east-1",
        "client.credentials-provider" -> "software.amazon.awssdk.auth.credentials.EnvironmentVariableCredentialsProvider"
    ).foreach { case (k,v) => b.config("spark.sql.catalog.af."+k,v) }
    val spark = b.getOrCreate()
    spark.sql("CREATE NAMESPACE IF NOT EXISTS af.aviation")
    spark
  }

  def main(args: Array[String]): Unit = {
    val s = session()
    try s.sql("SHOW TABLES IN af.aviation").show(false) finally s.stop()
  }
}
