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
      _ <- Fences.make[IO](ProducerConfig.Default, FencesConfig(commitWindow = 50.millis), fake.producerOf, Log.empty).use {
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

  test("acquire keeps a live fence, replaces a gone one; renew and release end the old fence") {
    val result = for {
      fake <- FakeProducer.of(commits = List(new ProducerFencedException("taken over").asLeft))
      _ <- Fences.make[IO](ProducerConfig.Default, FencesConfig(), fake.producerOf, Log.empty).use { fences =>
        for {
          first <- fences.acquire(id)
          same <- fences.acquire(id)
          _ <- first.producer.send(record("a")).attempt // fenced: the fence is gone
          second <- fences.acquire(id)
          third <- fences.renew(id)
          secondWrite <- second.producer.send(record("b")).attempt
          _ <- fences.release(id)
          thirdWrite <- third.producer.send(record("c")).attempt
          inits <- fake.calls.map { _.count { _ == "init" } }
        } yield {
          (same eq first) shouldEqual true
          (second eq first) shouldEqual false
          secondWrite.left.toOption.collect { case e: FenceError.Fenced => e.id } shouldEqual id.some
          thirdWrite.left.toOption.collect { case e: FenceError.Fenced => e.id } shouldEqual id.some
          inits shouldEqual 3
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
    Fences.Failure.of(new TimeoutException("x")) shouldEqual Fences.Failure.Uncertain
    Fences.Failure.of(new KafkaException("x")) shouldEqual Fences.Failure.Abortable
  }
}

object FencesSpec {

  private val topic: Topic = "journal"

  def record(key: String): ProducerRecord[String, ByteVector] =
    ProducerRecord(topic = topic, value = ByteVector.empty, key = key)

  final class FakeProducer(
    callsRef: Ref[IO, List[String]],
    commitsRef: Ref[IO, List[Either[Throwable, Unit]]],
    offsetRef: Ref[IO, Long],
    commitDelay: FiniteDuration,
  ) {

    def calls: IO[List[String]] = callsRef.get.map { _.reverse }

    private def call(name: String): IO[Unit] = callsRef.update { name :: _ }

    val producerOf: ProducerOf[IO] = { (_: ProducerConfig) => Resource.pure[IO, Producer[IO]](producer) }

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
    def of(commits: List[Either[Throwable, Unit]] = Nil, commitDelay: FiniteDuration = Duration.Zero): IO[FakeProducer] = {
      for {
        calls <- Ref[IO].of(List.empty[String])
        commitsRef <- Ref[IO].of(commits)
        offset <- Ref[IO].of(0L)
      } yield new FakeProducer(calls, commitsRef, offset, commitDelay)
    }
  }
}
