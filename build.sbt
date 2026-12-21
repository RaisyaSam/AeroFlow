ThisBuild / scalaVersion := "2.12.18"
name := "aeroflow"
version := "0.1.0-SNAPSHOT"

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-sql" % "3.5.7",
  "org.apache.iceberg" %% "iceberg-spark-runtime-3.5" % "1.10.1",
  "org.apache.iceberg" % "iceberg-aws-bundle" % "1.10.1",
  "com.h2database" % "h2" % "2.3.232",
  "org.scalatest" %% "scalatest-funsuite" % "3.2.19" % Test
)

Test / parallelExecution := false
fork := true
initialize := {
  val _ = initialize.value
  require(sys.props("java.specification.version") == "17", "Use JDK 17 (make jdk17 on Apple Silicon)")
}
javaOptions ++= Seq("-Xmx1500m", "-Duser.timezone=UTC", "-Dspark.ui.enabled=false",
  "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED", "--add-opens=java.base/java.nio=ALL-UNNAMED")

lazy val stageCluster = taskKey[Unit]("Stage runtime and test jars for the standalone cluster")
stageCluster := {
  val jars = (Test / dependencyClasspath).value.map(_.data).filter(_.getName.endsWith(".jar")) ++
    Seq((Compile / packageBin).value, (Test / packageBin).value)
  val home = baseDirectory.value / "var" / "spark"
  IO.delete(home / "jars")
  IO.createDirectory(home / "jars")
  jars.distinct.foreach(f => IO.copyFile(f, home / "jars" / f.getName))
  val delivery = baseDirectory.value / "var" / "generated" / "v1-small-42-normal-KUL-clean"
  require((delivery / "manifest.txt").exists, "Run make fixture before staging")
  IO.delete(home / "fixture")
  IO.copyFile(delivery / "manifest.txt", home / "fixture" / "manifest.txt")
  Seq("airports","aircraft","airlines","flight_occurrences","bookings","passenger_flight_events",
    "passenger_profiles","flight_schedules","cancellations","flight_delays","operational_events").foreach { table =>
    IO.copyDirectory(delivery / table, home / "fixture" / table)
  }
  IO.write(home / "RELEASE", "Spark 3.5.7")
}

Compile / mainClass := Some("aeroflow.MissingFlight")

// Spark 3.5's service-date predicate pushdown uses the JDK calendar bridge.
Compile / run / javaOptions += "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED"
