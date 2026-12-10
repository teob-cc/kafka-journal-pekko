package com.evolution.kafka.journal.replicator

import cats.effect.unsafe.implicits.global
import cats.effect.{IO, Ref, Resource}
import cats.syntax.all.*
import com.evolutiongaming.smetrics.*
import org.scalatest.funsuite.AsyncFunSuite
import org.scalatest.matchers.should.Matchers

class ReplicatorMetricsSpec extends AsyncFunSuite with Matchers {

  /** Registers nothing, but records the kind and the name of every collector asked for */
  private def recording(names: Ref[IO, List[String]]): CollectorRegistry[IO] = new CollectorRegistry[IO] {
    private val empty = CollectorRegistry.empty[IO]

    private def record[A](kind: String, name: String)(registered: Resource[IO, A]): Resource[IO, A] =
      Resource.eval(names.update { s"$kind $name" :: _ }) *> registered

    def gauge[A, B[_]](name: String, help: String, labels: A)(implicit
      magnet: LabelsMagnet[A, B],
    ): Resource[IO, B[Gauge[IO]]] = record("gauge", name)(empty.gauge(name, help, labels))

    def gaugeInitialized[A, B[_]](name: String, help: String, labels: A)(implicit
      magnet: LabelsMagnetInitialized[A, B],
    ): Resource[IO, B[Gauge[IO]]] = record("gauge", name)(empty.gaugeInitialized(name, help, labels))

    def counter[A, B[_]](name: String, help: String, labels: A)(implicit
      magnet: LabelsMagnet[A, B],
    ): Resource[IO, B[Counter[IO]]] = record("counter", name)(empty.counter(name, help, labels))

    def counterInitialized[A, B[_]](name: String, help: String, labels: A)(implicit
      magnet: LabelsMagnetInitialized[A, B],
    ): Resource[IO, B[Counter[IO]]] = record("counter", name)(empty.counterInitialized(name, help, labels))

    def summary[A, B[_]](name: String, help: String, quantiles: Quantiles, labels: A)(implicit
      magnet: LabelsMagnet[A, B],
    ): Resource[IO, B[Summary[IO]]] = record("summary", name)(empty.summary(name, help, quantiles, labels))

    def summaryInitialized[A, B[_]](name: String, help: String, quantiles: Quantiles, labels: A)(implicit
      magnet: LabelsMagnetInitialized[A, B],
    ): Resource[IO, B[Summary[IO]]] =
      record("summary", name)(empty.summaryInitialized(name, help, quantiles, labels))

    def histogram[A, B[_]](name: String, help: String, buckets: Buckets, labels: A)(implicit
      magnet: LabelsMagnet[A, B],
    ): Resource[IO, B[Histogram[IO]]] = record("histogram", name)(empty.histogram(name, help, buckets, labels))

    def histogramInitialized[A, B[_]](name: String, help: String, buckets: Buckets, labels: A)(implicit
      magnet: LabelsMagnetInitialized[A, B],
    ): Resource[IO, B[Histogram[IO]]] =
      record("histogram", name)(empty.histogramInitialized(name, help, buckets, labels))

    def info[A, B[_]](name: String, help: String, labels: A)(implicit
      magnet: LabelsMagnet[A, B],
    ): Resource[IO, B[Info[IO]]] = record("info", name)(empty.info(name, help, labels))
  }

  private def latencyMetrics(make: CollectorRegistry[IO] => Resource[IO, Replicator.Metrics[IO]]) = {
    for {
      names <- Ref[IO].of(List.empty[String])
      _ <- make(recording(names)).use_
      names <- names.get
    } yield names.filter { _.contains("_replication_latency") }
  }

  test("the overload with the config registers the latency metric the config names") {
    val config = ReplicatorConfig(
      replicationLatencyKind = TopicReplicatorMetrics.ReplicationLatencyKind.Histogram,
    )
    latencyMetrics { registry => Replicator.Metrics.make(registry, "clientId", config) }
      .map { _ shouldEqual List("histogram replicator_replication_latency_seconds") }
      .unsafeToFuture()
  }

  test("the overload without the config registers the summary") {
    latencyMetrics { registry => Replicator.Metrics.make(registry, "clientId") }
      .map { _ shouldEqual List("summary replicator_replication_latency") }
      .unsafeToFuture()
  }
}
