import sbt.*

object Dependencies {
  val ScalaTest = "org.scalatest" %% "scalatest" % "3.2.20"
  val CassandraDriver4 = "org.apache.cassandra" % "java-driver-core" % "4.19.0"
  val KafkaClients = "org.apache.kafka" % "kafka-clients" % "4.4.0"
  // patched versions pinned, as upstream: kafka-clients and the drivers bring older ones
  val Lz4 = "at.yawk.lz4" % "lz4-java" % "1.15.0"
  val PlayJson = "org.playframework" %% "play-json" % "3.0.6"
  val Jsoniter = "com.github.plokhotnyuk.jsoniter-scala" %% "jsoniter-scala-core" % "2.39.1"

  object Cats {
    val Core = "org.typelevel" %% "cats-core" % "2.13.0"
    val Effect = "org.typelevel" %% "cats-effect" % "3.7.1"
  }

  object Jackson {
    private val version = "2.23.0"
    val Core = "com.fasterxml.jackson.core" % "jackson-core" % version
    val Databind = "com.fasterxml.jackson.core" % "jackson-databind" % version
    val Jdk8 = "com.fasterxml.jackson.datatype" % "jackson-datatype-jdk8" % version
    val Jsr310 = "com.fasterxml.jackson.datatype" % "jackson-datatype-jsr310" % version
    val ParameterNames = "com.fasterxml.jackson.module" % "jackson-module-parameter-names" % version
    val Scala = "com.fasterxml.jackson.module" %% "jackson-module-scala" % version
  }

  object Logback {
    private val version = "1.6.8"
    val Core = "ch.qos.logback" % "logback-core" % version
    val Classic = "ch.qos.logback" % "logback-classic" % version
  }

  object Slf4j {
    private val version = "2.0.20"
    val Api = "org.slf4j" % "slf4j-api" % version
    val Log4jOverSlf4j = "org.slf4j" % "log4j-over-slf4j" % version
  }

  object Pekko {
    private val version = "1.7.1"
    val Actor = "org.apache.pekko" %% "pekko-actor" % version
    val Testkit = "org.apache.pekko" %% "pekko-testkit" % version
    val Stream = "org.apache.pekko" %% "pekko-stream" % version
    val Persistence = "org.apache.pekko" %% "pekko-persistence" % version
    val PersistenceTck = "org.apache.pekko" %% "pekko-persistence-tck" % version
    val Slf4j = "org.apache.pekko" %% "pekko-slf4j" % version
  }

  object Scodec {
    val Bits = "org.scodec" %% "scodec-bits" % "1.2.5"
    val Core = "org.scodec" %% "scodec-core" % "2.3.3"
  }

  object Pureconfig {
    private val version = "0.17.12"
    val Core = "com.github.pureconfig" %% "pureconfig-core" % version
    val Cats = "com.github.pureconfig" %% "pureconfig-cats" % version
    val Generic = "com.github.pureconfig" %% "pureconfig-generic-scala3" % version
  }

  object Circe {
    private val version = "0.14.17"
    val Core = "io.circe" %% "circe-core" % version
    val Generic = "io.circe" %% "circe-generic" % version
    val Jawn = "io.circe" %% "circe-jawn" % version
  }

  object TestContainers {
    private val version = "1.21.4"
    val Kafka = "org.testcontainers" % "kafka" % version
    val Cassandra = "org.testcontainers" % "cassandra" % version
  }
}
