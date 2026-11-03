ThisBuild / organization := "com.senzing"
ThisBuild / version := "0.1.0"
// Spark 4.0 is built for Scala 2.13. Pin to the exact target cluster's 2.13.x.
ThisBuild / scalaVersion := "2.13.16"

// Spark stays on the 4.0 series (provided — the cluster provides it).
val sparkVersion = "4.0.2"
// Spark 4.0 ships Jackson 2.18.x; keep ours aligned. Jackson is BUNDLED (used to emit Senzing JSON on
// executors) but pinned to the cluster's version so there is no conflict.
val jacksonVersion = "2.18.2"
// Spark 4.0.x ships zstd-jni 1.5.6-9 (spark-parent pom); ZstdCodec is compiled against it.
val zstdJniVersion = "1.5.6-9"

// Spark on Java 17+/21 requires these module opens to run the driver + spark-local tests.
val sparkJavaOpens: Seq[String] = Seq(
  "java.base/java.lang",
  "java.base/java.lang.invoke",
  "java.base/java.lang.reflect",
  "java.base/java.io",
  "java.base/java.net",
  "java.base/java.nio",
  "java.base/java.util",
  "java.base/java.util.concurrent",
  "java.base/java.util.concurrent.atomic",
  "java.base/sun.nio.ch",
  "java.base/sun.nio.cs",
  "java.base/sun.security.action",
  "java.base/sun.util.calendar",
  "java.base/jdk.internal.ref",
  "java.base/jdk.internal.misc"
).map(p => s"--add-opens=$p=ALL-UNNAMED")

lazy val root = (project in file("."))
  .settings(
    name := "sz-json-delta",
    libraryDependencies ++= Seq(
      // Spark is on the cluster — never bundled.
      "org.apache.spark" %% "spark-core" % sparkVersion % Provided,
      "org.apache.spark" %% "spark-sql"  % sparkVersion % Provided,
      // zstd-jni is bundled with Spark (4.0.1 and 4.0.2 both ship 1.5.6-9); never bundled here.
      // Keep this version equal to the cluster image's spark jars/zstd-jni-*.jar.
      "com.github.luben" % "zstd-jni" % zstdJniVersion % Provided,
      // Parse/canonicalise records on executors. Bundled, pinned to the cluster's Jackson.
      "com.fasterxml.jackson.core" % "jackson-databind" % jacksonVersion,
      "org.scalatest"             %% "scalatest"        % "3.2.19" % Test
    ),
    // Never calls the Senzing engine: no SDK jar or native-lib staging. Keep the assembly lean.
    assembly / assemblyJarName := "sz-json-delta-assembly.jar",
    assembly / assemblyMergeStrategy := {
      // Our ServiceLoader entry for ZstdCodec must survive: it is what lets a bare
      // `spark-shell --jars <assembly>` read .zst with no --conf (see FAQ running/zstd-jsonl-codec).
      case PathList("META-INF", "services", "org.apache.hadoop.io.compress.CompressionCodec") =>
        MergeStrategy.first
      case PathList("META-INF", _*) => MergeStrategy.discard
      case "module-info.class"      => MergeStrategy.discard
      case _                        => MergeStrategy.first
    },
    // Driver + spark-local tests need the module opens on Java 17/21.
    Test / fork := true,
    Test / javaOptions ++= sparkJavaOpens,
    run / fork := true,
    run / javaOptions ++= sparkJavaOpens,
    scalacOptions ++= Seq("-deprecation", "-feature", "-unchecked", "-Xlint")
  )
