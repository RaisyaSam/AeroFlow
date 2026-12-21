package aeroflow.lake

import aeroflow.quality.Policy

import java.nio.file.Path
import java.sql.Timestamp
import java.time.Instant
import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.StringType

object Silver {
  // Preserve the unmodified input in each reject, including the discarded copy of a duplicate.
  def classify(df: DataFrame, keys: Seq[String], rule: Column): DataFrame = {
    val w = Window.partitionBy(keys.map(col):_*)
    val order = w.orderBy(col("violation").asc_nulls_first,col("rawRecord"),col("sourceFile"))
    df.withColumn("violation",rule)
      .withColumn("ordinal",row_number().over(order))
      .withColumn("rule",coalesce(col("violation"),when(col("ordinal")>1,"DUPLICATE")))
      .drop("ordinal","violation")
  }

  def process(spark: SparkSession,batch: Batch,stage: Path,policy: Policy): Map[String,DataFrame] = {
    import spark.implicits._
    val processed = Timestamp.from(Instant.now)
    var clean = Map.empty[String,DataFrame]
    var rejects = Vector.empty[DataFrame]
    var cached = Vector.empty[DataFrame]
    def input(name: String): DataFrame = {
      val raw = Bronze.read(spark,batch,name)
      val original = struct(Contracts.schemas(name).fieldNames.map(col):_*)
      raw.withColumn("rawRecord",to_json(original,Map("ignoreNullFields"->"false")))
    }
    def save(name: String, df: DataFrame, keys: Seq[String], rule: Column = lit(null).cast("string")): Unit = {
      val fields = Contracts.schemas(name).fields.filterNot(f =>
        name == "flight_occurrences" && Set("departed","arrived")(f.name))
      val missing = fields.map(f => if (f.dataType==StringType)
        col(f.name).isNull || length(trim(col(f.name)))===0 else col(f.name).isNull).reduce(_ || _)
      val missingId = if (keys.contains("occurrence"))
        col("occurrence").isNull || length(trim(col("occurrence")))===0 else lit(false)
      val checked = classify(df,keys,when(missingId,"MISSING_FLIGHT_ID")
        .when(missing,"MISSING_FIELD").otherwise(rule))
        .withColumn("batchId",lit(batch.id)).persist()
      cached :+= checked
      val valid = checked.filter($"rule".isNull).drop("rule","rawRecord")
      val dir = stage.resolve("silver").resolve(name).toString
      valid.write.parquet(dir)
      clean += name -> spark.read.parquet(dir)
      rejects :+= checked.filter($"rule".isNotNull)
        .select(lit(name).as("sourceTable"),$"sourceFile",$"batchId",lit(processed).as("processedUtc"),
          $"rule",concat(lit(name + ": "), lower(regexp_replace($"rule","_"," "))).as("reason"),$"rawRecord")
      println(s"Silver $name")
    }
    try {
      val zones = java.time.ZoneId.getAvailableZoneIds
      val goodZone = udf((s:String) => s != null && zones.contains(s))
      save("airports",input("airports"),Seq("code"),
        when(!$"code".rlike("^[A-Z]{3}$") || !goodZone($"zone"),"INVALID_AIRPORT"))
      save("airlines",input("airlines"),Seq("carrier"))
      save("aircraft",input("aircraft"),Seq("aircraft"),when($"seats"<=0,"BAD_CAPACITY"))
      save("passenger_profiles",input("passenger_profiles"),Seq("traveller"))
      def lookup(side: String) = broadcast(clean("airports").select($"code".as(side),$"zone".as(side+"Zone")))
      val schedules = input("flight_schedules")
        .join(lookup("origin"),Seq("origin"),"left").join(lookup("destination"),Seq("destination"),"left")
        .join(broadcast(clean("airlines").select($"carrier",lit(true).as("knownAirline"))),Seq("carrier"),"left")
        .join(broadcast(clean("aircraft").select("aircraft","seats")),Seq("aircraft"),"left")
        .withColumn("localDeparture",expr("cast(from_utc_timestamp(scheduledUtc, originZone) as timestamp_ntz)"))
        .withColumn("localArrival",expr("cast(from_utc_timestamp(plannedArrival, destinationZone) as timestamp_ntz)"))
      save("flight_schedules",schedules,Seq("occurrence"),
        when($"originZone".isNull || $"destinationZone".isNull || $"origin"===$"destination","INVALID_ROUTE")
          .when($"knownAirline".isNull,"UNKNOWN_AIRLINE").when($"seats".isNull,"UNKNOWN_AIRCRAFT")
          .when($"plannedArrival"<=$"scheduledUtc","INVALID_SCHEDULE"))
      val key = Contracts.schemas("flight_schedules").fieldNames.toSeq
      val ops = input("flight_occurrences").join(clean("flight_schedules").drop("sourceFile","batchId","knownAirline"),key,"left")
      val w = Window.partitionBy("occurrence")
      val versions = ops.withColumn("latest",max("revision").over(w))
        .withColumn("conflict",min("status").over(w.partitionBy("occurrence","revision")) =!=
          max("status").over(w.partitionBy("occurrence","revision")))
      val cancelled = $"status"==="CANCELLED"
      save("flight_occurrences",versions,Seq("occurrence"),
        when($"seats".isNull,"INVALID_SCHEDULE_REFERENCE").when($"revision" < $"latest","SUPERSEDED")
          .when($"conflict","CONFLICTING_STATUS").when(!$"status".isin("OPERATED","CANCELLED"),"UNKNOWN_STATUS")
          .when($"load"<0 || $"load">$"seats","CAPACITY")
          .when(cancelled && ($"departed".isNotNull || $"arrived".isNotNull || $"load"=!=0),"CANCELLED_ACTIVITY")
          .when(!cancelled && ($"departed".isNull || $"arrived".isNull || $"arrived"<=$"departed"),"INVALID_TIMELINE")
          .when($"delayMinutes"<0 || (!cancelled && unix_timestamp($"departed")-unix_timestamp($"scheduledUtc") =!= $"delayMinutes"*60),"BAD_DELAY"))
      val flights = clean("flight_occurrences")
      val operating = flights.where("status='OPERATED'")
      val books = input("bookings").join(operating.select("occurrence","seats","departed"),Seq("occurrence"),"left")
        .join(clean("passenger_profiles").select("traveller","tier"),Seq("traveller"),"left")
      save("bookings",books,Seq("booking"),when($"tier".isNull || $"departed".isNull,"ORPHAN_BOOKING")
        .when($"seat"<1 || $"seat">$"seats","BAD_SEAT").when($"bookedUtc">=$"departed","BOOKED_TOO_LATE"))
      val eventKey = aeroflow.Analytics.key ++ Seq("occurrence","departed")
      val events = input("passenger_flight_events")
        .join(operating.select((eventKey :+ "arrived").map(col):_*),eventKey,"left")
        .join(clean("bookings").select("traveller","booking","occurrence","seat","bookedUtc"),
          Seq("traveller","booking","occurrence","seat"),"left")
        .withColumn("late",expr(s"receivedUtc > departed + interval ${policy.lateHours} hours"))
      save("passenger_flight_events",events,Seq("eventId"),
        when($"arrived".isNull,"ORPHAN_FLIGHT").when($"bookedUtc".isNull,"INVALID_BOOKING")
          .when($"boardedUtc">=$"departed" || $"bookedUtc">=$"boardedUtc" || $"receivedUtc"<$"boardedUtc","INVALID_BOARDING_TIME"))
      save("flight_delays",input("flight_delays").join(operating.select("occurrence","delayMinutes","departed"),
        Seq("occurrence","delayMinutes"),"left"),Seq("occurrence"),
        when($"departed".isNull || $"delayMinutes"<=0,"INVALID_DELAY"))
      save("cancellations",input("cancellations").join(flights.where("status='CANCELLED'")
        .select("occurrence","scheduledUtc"),Seq("occurrence"),"left"),Seq("occurrence"),
        when($"scheduledUtc".isNull || $"cancelledUtc">=$"scheduledUtc","INVALID_CANCELLATION"))
      val history = input("operational_events").join(flights.select("occurrence","departed","arrived"),Seq("occurrence"),"left")
        .join(clean("cancellations").select("occurrence","cancelledUtc"),Seq("occurrence"),"left")
      val expected = when($"kind"==="DEPARTED",$"departed").when($"kind"==="ARRIVED",$"arrived")
        .when($"kind"==="CANCELLED",$"cancelledUtc")
      save("operational_events",history,Seq("occurrence","kind"),
        when(expected.isNull || expected =!= $"eventUtc","INVALID_HISTORY"))
      rejects.reduce(_.unionByName(_)).write.parquet(stage.resolve("quarantine").toString)
      clean
    } finally cached.foreach(_.unpersist())
  }
}
