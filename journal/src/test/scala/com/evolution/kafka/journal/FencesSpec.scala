package com.evolution.kafka.journal

import cats.data.NonEmptyMap as Nem
import cats.effect.unsafe.implicits.global
import cats.effect.{IO, Ref, Resource}
import cats.syntax.all.*
import com.evolution.kafka.journal.IOSuite.*
import com.evolutiongaming.catshelper.Log
import com.evolutiongaming.skafka.consumer.ConsumerGroupMetadata
import com.evolutiongaming.skafka.producer.*
import com.evolutiongaming.skafka.{
  ClientMetric,
  Offset,
  OffsetAndMetadata,
  Partition,
  PartitionInfo,
  ToBytes,
  Topic,
  TopicPartition,
}
import org.apache.kafka.common.KafkaException
import org.apache.kafka.common.Uuid
import org.apache.kafka.common.errors.{ProducerFencedException, TimeoutException}
import org.scalatest.funsuite.AsyncFunSuite
import org.scalatest.matchers.should.Matchers
import scodec.bits.ByteVector

import scala.concurrent.duration.*

class FencesSpec extends AsyncFunSuite with Matchers {
  import FencesSpec.*

  private val id = FenceId("svc.wallet.shard-7")

  test("writes that arrive within the window share one transaction, and complete after its commit") {
    val result = for {
      fake <- FakeProducer.of()
      _ <- Fences.make[IO](
        ProducerConfig.Default,
        FencesConfig(commitWindow = 50.millis),
        fake.producerOf,
        Log.empty,
      ).use {
        fences =>
          for {
            fence <- fences.acquire(id)
            offsets <- List(record("a"), record("b"), record("c")).parTraverse { fence.producer.send }
            calls <- fake.calls
          } yield {
            offsets.map { _.offset.value }.sorted shouldEqual List(0L, 1L, 2L)
            calls.map { c => if (c.startsWith("send")) "send" else c } shouldEqual
              List("init", "begin", "send", "send", "send", "commit")
            calls.filter { _.startsWith("send") }.toSet shouldEqual Set("send a", "send b", "send c")
          }
      }
    } yield ()
    result.run()
  }

  test("a fenced commit ends the fence: the write fails, and so does every later one, unsent") {
    val result = for {
      fake <- FakeProducer.of(commits = List(new ProducerFencedException("taken over").asLeft))
      _ <- Fences.make[IO](ProducerConfig.Default, FencesConfig(), fake.producerOf, Log.empty).use { fences =>
        for {
          fence <- fences.acquire(id)
          first <- fence.producer.send(record("a")).attempt
          live <- fence.live
          second <- fence.producer.send(record("b")).attempt
          calls <- fake.calls
        } yield {
          first.left.toOption.collect { case e: FenceError.Fenced => e.id } shouldEqual id.some
          live shouldEqual false
          second.left.toOption.collect { case e: FenceError.Fenced => e.id } shouldEqual id.some
          calls should not contain "send b"
        }
      }
    } yield ()
    result.run()
  }

  test("a commit that times out is retried once; when it times out again its outcome is unknown") {
    val timeout = new TimeoutException("commit timed out")
    val result = for {
      once <- FakeProducer.of(commits = List(timeout.asLeft, ().asRight))
      _ <- Fences.make[IO](ProducerConfig.Default, FencesConfig(), once.producerOf, Log.empty).use { fences =>
        for {
          fence <- fences.acquire(id)
          written <- fence.producer.send(record("a")).attempt
          live <- fence.live
        } yield {
          written.isRight shouldEqual true
          live shouldEqual true
        }
      }
      twice <- FakeProducer.of(commits = List(timeout.asLeft, timeout.asLeft))
      _ <- Fences.make[IO](ProducerConfig.Default, FencesConfig(), twice.producerOf, Log.empty).use { fences =>
        for {
          fence <- fences.acquire(id)
          written <- fence.producer.send(record("a")).attempt
          live <- fence.live
        } yield {
          written.left.toOption.collect { case e: FenceError.Uncertain => e.id } shouldEqual id.some
          live shouldEqual false
        }
      }
    } yield ()
    result.run()
  }

  test("an abortable failure aborts the transaction and keeps the fence") {
    val result = for {
      fake <- FakeProducer.of(commits = List(new KafkaException("record too large").asLeft))
      _ <- Fences.make[IO](ProducerConfig.Default, FencesConfig(), fake.producerOf, Log.empty).use { fences =>
        for {
          fence <- fences.acquire(id)
          first <- fence.producer.send(record("a")).attempt
          live <- fence.live
          second <- fence.producer.send(record("b")).attempt
          calls <- fake.calls
        } yield {
          first.left.toOption.collect { case e: FenceError.Aborted => e.id } shouldEqual id.some
          live shouldEqual true
          second.isRight shouldEqual true
          calls should contain("abort")
        }
      }
    } yield ()
    result.run()
  }

  test("acquire takes a fresh epoch even while this node's fence looks live, and ends that fence") {
    // A acquires, B takes the id over elsewhere, A acquires again without having tried a write:
    // A's fence still looks live here, and only a new initTransactions stops B from committing
    val result = for {
      fake <- FakeProducer.of()
      _ <- Fences.make[IO](ProducerConfig.Default, FencesConfig(), fake.producerOf, Log.empty).use { fences =>
        for {
          first <- fences.acquire(id)
          firstLive <- first.live
          second <- fences.acquire(id)
          firstLiveAfter <- first.live
          firstWrite <- first.producer.send(record("a")).attempt
          current <- fences.current(id)
          _ <- fences.release(id)
          secondWrite <- second.producer.send(record("b")).attempt
          released <- fences.current(id)
          calls <- fake.calls
        } yield {
          firstLive shouldEqual true
          (second eq first) shouldEqual false
          firstLiveAfter shouldEqual false
          firstWrite.left.toOption.collect { case e: FenceError.Fenced => e.id } shouldEqual id.some
          current.exists { _ eq second } shouldEqual true
          secondWrite.left.toOption.collect { case e: FenceError.Fenced => e.id } shouldEqual id.some
          released shouldEqual none
          calls.count { _ == "init" } shouldEqual 2
          calls.filter { _.startsWith("send") } shouldEqual Nil
        }
      }
    } yield ()
    result.run()
  }

  test("current finds a live fence without a broker call, and no fence once it is gone") {
    val result = for {
      fake <- FakeProducer.of(commits = List(new ProducerFencedException("taken over").asLeft))
      _ <- Fences.make[IO](ProducerConfig.Default, FencesConfig(), fake.producerOf, Log.empty).use { fences =>
        for {
          none0 <- fences.current(id)
          fence <- fences.acquire(id)
          live <- fences.current(id)
          _ <- fence.producer.send(record("a")).attempt
          gone <- fences.current(id)
          inits <- fake.calls.map { _.count { _ == "init" } }
        } yield {
          none0 shouldEqual none
          live.exists { _ eq fence } shouldEqual true
          gone shouldEqual none
          inits shouldEqual 1
        }
      }
    } yield ()
    result.run()
  }

  test("a commit that timed out and is fenced on its retry may have landed: uncertain, not fenced") {
    val result = for {
      fake <- FakeProducer.of(commits =
        List(new TimeoutException("commit timed out").asLeft, new ProducerFencedException("taken over").asLeft),
      )
      _ <- Fences.make[IO](ProducerConfig.Default, FencesConfig(), fake.producerOf, Log.empty).use { fences =>
        for {
          fence <- fences.acquire(id)
          written <- fence.producer.send(record("a")).attempt
          live <- fence.live
          calls <- fake.calls
        } yield {
          written.left.toOption.collect { case e: FenceError.Uncertain => e.id } shouldEqual id.some
          live shouldEqual false
          calls.count { _ == "commit" } shouldEqual 2
        }
      }
    } yield ()
    result.run()
  }

  test("after an uncertain commit only the batch in flight is uncertain; writes never sent fail as fenced") {
    val timeout = new TimeoutException("commit timed out")
    val result = for {
      fake <- FakeProducer.of(commits = List(timeout.asLeft, timeout.asLeft), commitDelay = 100.millis)
      _ <- Fences.make[IO](ProducerConfig.Default, FencesConfig(), fake.producerOf, Log.empty).use { fences =>
        for {
          fence <- fences.acquire(id)
          inFlight <- fence.producer.send(record("a")).attempt.start
          _ <- IO.sleep(50.millis)
          queued <- fence.producer.send(record("b")).attempt.start
          inFlight <- inFlight.joinWithNever
          queued <- queued.joinWithNever
          later <- fence.producer.send(record("c")).attempt
          calls <- fake.calls
        } yield {
          inFlight.left.toOption.collect { case e: FenceError.Uncertain => e.id } shouldEqual id.some
          queued.left.toOption.collect { case e: FenceError.Fenced => e.id } shouldEqual id.some
          later.left.toOption.collect { case e: FenceError.Fenced => e.id } shouldEqual id.some
          calls.filter { _.startsWith("send") } shouldEqual List("send a")
        }
      }
    } yield ()
    result.run(5.seconds)
  }

  test("a fence's producer keeps the retries and in-flight requests idempotence needs") {
    val result = for {
      fake <- FakeProducer.of()
      config = ProducerConfig.Default.copy(retries = 0, maxInFlightRequestsPerConnection = 10)
      _ <- Fences.make[IO](config, FencesConfig(), fake.producerOf, Log.empty).use { fences =>
        for {
          _ <- fences.acquire(id)
          configs <- fake.configs
        } yield {
          configs.map { c =>
            (c.idempotence, c.retries, c.maxInFlightRequestsPerConnection, c.transactionalId)
          } shouldEqual
            List((true, 10, 5, id.value.some))
        }
      }
    } yield ()
    result.run()
  }

  test("a release while a transaction is in flight waits for it, and its write is answered") {
    val result = for {
      fake <- FakeProducer.of(commitDelay = 200.millis)
      _ <- Fences.make[IO](ProducerConfig.Default, FencesConfig(), fake.producerOf, Log.empty).use { fences =>
        for {
          fence <- fences.acquire(id)
          write <- fence.producer.send(record("a")).attempt.start
          _ <- IO.sleep(50.millis)
          _ <- fences.release(id)
          written <- write.joinWithNever
        } yield {
          written.isRight shouldEqual true
        }
      }
    } yield ()
    result.run(5.seconds)
  }

  test("failures are told apart through their causes") {
    Fences.Failure.of(new KafkaException("wrapped", new ProducerFencedException("x"))) shouldEqual Fences.Failure.Fatal
    Fences.Failure.of(Fences.CommitUncertain(new ProducerFencedException("x"), new TimeoutException("y"))) shouldEqual
      Fences.Failure.Uncertain
    Fences.Failure.of(new TimeoutException("x")) shouldEqual Fences.Failure.Uncertain
    Fences.Failure.of(new KafkaException("x")) shouldEqual Fences.Failure.Abortable
  }
}

object FencesSpec {

  private val topic: Topic = "journal"

  def record(key: String): ProducerRecord[String, ByteVector] =
    ProducerRecord(topic = topic, value = ByteVector.empty, key = key)

  final class FakeProducer(
    configsRef: Ref[IO, List[ProducerConfig]],
    callsRef: Ref[IO, List[String]],
    commitsRef: Ref[IO, List[Either[Throwable, Unit]]],
    offsetRef: Ref[IO, Long],
    commitDelay: FiniteDuration,
  ) {

    def calls: IO[List[String]] = callsRef.get.map { _.reverse }

    private def call(name: String): IO[Unit] = callsRef.update { name :: _ }

    def configs: IO[List[ProducerConfig]] = configsRef.get.map { _.reverse }

    val producerOf: ProducerOf[IO] = { (config: ProducerConfig) =>
      Resource.eval(configsRef.update { config :: _ }).as(producer)
    }

    val producer: Producer[IO] = new Producer[IO] {

      def initTransactions: IO[Unit] = call("init")

      def beginTransaction: IO[Unit] = call("begin")

      def commitTransaction: IO[Unit] = {
        call("commit") *> IO.sleep(commitDelay) *> commitsRef.modify {
          case head :: tail => (tail, head)
          case Nil => (Nil, ().asRight)
        }.rethrow
      }

      def abortTransaction: IO[Unit] = call("abort")

      def sendOffsetsToTransaction(
        offsets: Nem[TopicPartition, OffsetAndMetadata],
        consumerGroupMetadata: ConsumerGroupMetadata,
      ): IO[Unit] = IO.unit

      def send[K, V](
        record: ProducerRecord[K, V],
      )(implicit
        toBytesK: ToBytes[IO, K],
        toBytesV: ToBytes[IO, V],
      ): IO[IO[RecordMetadata]] = {
        for {
          _ <- call(s"send ${ record.key.getOrElse("") }")
          offset <- offsetRef.getAndUpdate { _ + 1 }
          offset <- Offset.of[IO](offset)
        } yield RecordMetadata(TopicPartition(record.topic, Partition.min), offset = offset.some).pure[IO]
      }

      def partitions(topic: Topic): IO[List[PartitionInfo]] = IO.pure(Nil)

      def flush: IO[Unit] = IO.unit

      def clientMetrics: IO[Seq[ClientMetric[IO]]] = IO.pure(Seq.empty)

      def clientInstanceId(timeout: FiniteDuration): IO[Uuid] = IO.pure(Uuid.ZERO_UUID)
    }
  }

  object FakeProducer {
    def of(commits: List[Either[Throwable, Unit]] = Nil, commitDelay: FiniteDuration = Duration.Zero)
      : IO[FakeProducer] = {
      for {
        configs <- Ref[IO].of(List.empty[ProducerConfig])
        calls <- Ref[IO].of(List.empty[String])
        commitsRef <- Ref[IO].of(commits)
        offset <- Ref[IO].of(0L)
      } yield new FakeProducer(configs, calls, commitsRef, offset, commitDelay)
    }
  }
}
