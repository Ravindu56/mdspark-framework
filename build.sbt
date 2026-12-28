ThisBuild / organization := "io.github.ravindu56"
ThisBuild / version := "0.1.0-SNAPSHOT"
ThisBuild / scalaVersion := "2.13.18"
ThisBuild / scalacOptions ++= Seq("-deprecation", "-feature", "-unchecked", "-Xlint", "-Werror")

val sparkVersion = "4.2.0"
val sparkCore = "org.apache.spark" %% "spark-core" % sparkVersion

// Spark reaches into JDK internals; the MPI wrapper calls native code. Same file as bin/mdspark-rank.
val jvmOptions = settingKey[Seq[String]]("JVM options from bin/jvm.options")
ThisBuild / jvmOptions :=
  IO.readLines((ThisBuild / baseDirectory).value / "bin" / "jvm.options").filter(_.startsWith("--"))

lazy val common = Seq(
  libraryDependencies += "org.scalameta" %% "munit" % "1.3.7" % Test,
  Test / fork := true,
  Test / javaOptions ++= jvmOptions.value :+ "-Xmx1g"
)

lazy val root = (project in file("."))
  .aggregate(api, metrics, sync, core, allocator, examples, cli)
  .settings(name := "mdspark", publish / skip := true)

lazy val api = (project in file("mdspark-api")).settings(common, name := "mdspark-api")

lazy val sync =
  (project in file("mdspark-sync")).dependsOn(api).settings(common, name := "mdspark-sync")

// The version that Spark brings, so that the runtime classpath holds one Jackson.
val jackson = "com.fasterxml.jackson.core" % "jackson-databind" % "2.21.2"

lazy val metrics = (project in file("mdspark-metrics"))
  .settings(common, name := "mdspark-metrics", libraryDependencies += jackson)

lazy val allocator = (project in file("mdspark-allocator"))
  .settings(common, name := "mdspark-allocator", libraryDependencies += jackson)

lazy val core = (project in file("mdspark-core"))
  .dependsOn(api, metrics, sync % Test)
  .settings(common, name := "mdspark-core", libraryDependencies += sparkCore)

lazy val examples = (project in file("mdspark-examples"))
  .dependsOn(core, sync % Test)
  .settings(common, name := "mdspark-examples")

val stage = taskKey[File]("Copies the runtime classpath to target/stage/lib for bin/mdspark-rank")

lazy val cli = (project in file("mdspark-cli"))
  .dependsOn(core, sync, allocator, examples)
  .settings(
    common,
    name := "mdspark-cli",
    stage := {
      val lib = (ThisBuild / baseDirectory).value / "target" / "stage" / "lib"
      IO.delete(lib)
      (Runtime / fullClasspathAsJars).value.files
        .foreach(jar => IO.copyFile(jar, lib / jar.getName))
      lib
    }
  )
