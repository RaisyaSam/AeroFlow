package aeroflow

import aeroflow.ice.{JourneyTable,Recovery,Store}
import org.scalatest.funsuite.AnyFunSuite
import org.apache.spark.sql.functions._

class IcebergSpec extends AnyFunSuite {
  test("MinIO Iceberg v2 commits, late MERGE, evolution, audit, failed publication, rollback and replay") {
    val spark = Store.session()
    val name = "test_" + java.util.UUID.randomUUID().toString.replace("-","")
    try {
      Recovery.exercise(spark,name)
      val table = new JourneyTable(spark,name)
      assert(table.files.where(!col("file_path").startsWith("s3://"+Store.bucket+"/")).count()==0)
      val previous = table.current
      val conflict = table.rows.where("eventId=0").withColumn("seat",col("seat")+1)
      val ex = intercept[IllegalArgumentException](table.merge(conflict,"conflict"))
      assert(ex.getMessage.contains("Conflicting payload") && table.current==previous)
      val journal = java.nio.file.Files.readAllLines(Store.home.resolve("audit.tsv"))
      assert(journal.toArray.exists(r => r.toString.contains(name+"\toperator\tROLLBACK")))
      spark.sql(s"DROP TABLE ${table.table} PURGE")
      val scratch = "bench_" + java.util.UUID.randomUUID().toString.replace("-","")
      val target = "af.aviation." + scratch
      val ids = spark.range(0,256,1,4)
      ids.writeTo(target).using("iceberg").tableProperty("write.distribution-mode","none").create()
      try {
        def files = spark.table(target+".files").count()
        val before = files
        performance.Workloads.compact(spark,scratch)
        assert(files < before)
        assert(spark.table(target).orderBy("id").collect().toList == ids.toDF().orderBy("id").collect().toList)
      } finally spark.sql(s"DROP TABLE $target PURGE")
    } finally spark.stop()
  }
}
