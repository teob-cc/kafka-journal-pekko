package com.evolution.kafka.journal

import TestJsonCodec.instance
import cats.data.NonEmptyList as Nel
import cats.effect.{IO, Ref, Resource}
import cats.syntax.all.*
import com.evolution.kafka.journal.IOSuite.*
import com.evolution.kafka.journal.conversions.{KafkaRead, KafkaWrite}
import com.evolution.kafka.journal.eventual.EventualRead
import com.evolution.kafka.journal.util.PureConfigHelper.*
import com.evolution.kafka.journal.util.SkafkaHelper.*
import com.evolutiongaming.catshelper.{Log, LogOf}
import com.evolutiongaming.retry.{Retry, Strategy}
import com.evolutiongaming.skafka.producer.{Producer as KafkaProducer, ProducerConfig, ProducerOf, ProducerRecord}
import org.scalatest.wordspec.AsyncWordSpec
import play.api.libs.json.Json
import scodec.bits.ByteVector

import java.util.UUID
import scala.concurrent.duration.*
import scala.util.control.NoStackTrace

/**
 * Writes through fences (CORE-875): a new fence of an id ends the earlier one, here or in another
 * pool, and ends its open transaction; records of a transaction that never committed reach no
 * reader: neither a replay (with or without the head cache) nor the replicated journal.
 */
class JournalFencingIntSpec extends AsyncWordSpec with JournalSuite {
  import JournalFencingIntSpec.*
  import cats.effect.unsafe.implicits.global

  private implicit val kafkaRead: KafkaRead[IO, Payload] = KafkaRead.payloadKafkaRead[IO]
  private implicit val kafkaWrite: KafkaWrite[IO, Payload] = KafkaWrite.payloadKafkaWrite[IO]
  private implicit val eventualRead: EventualRead[IO, Payload] = EventualRead.payloadEventualRead[IO]
  private implicit val logOf: LogOf[IO] = LogOf.empty[IO]

  private val retry = Retry[IO, Throwable](Strategy.const(100.millis).limit(1.minute))

  private def event(seqNr: Int) = Event(SeqNr.unsafe(seqNr), payload = Payload.json(Json.obj("seqNr" -> seqNr)).some)

  private def events(seqNrs: Int*) = Nel.fromListUnsafe(seqNrs.toList.map(event))

  private def replay(journal: Journal[IO]) = journal.read[Payload]().map(_.seqNr.value).toList

  private def replicated(key: Key)(expected: Long*) = {
    retry {
      eventualJournal
        .read(key, SeqNr.min)
        .map(_.seqNr.value)
        .toList
        .flatMap { seqNrs =>
          if (seqNrs == expected.toList) IO.unit else NotYet.raiseError[IO, Unit]
        }
    }
  }

  private def fenceId = IO { FenceId(s"journal-fencing-int.${ UUID.randomUUID() }") }

  /**
   * A pool of fences, and journals that write every key through the fence held in `current`.
   */
  private def poolOf(headCache: Boolean): Resource[IO, (Fences[IO], Ref[IO, Option[Fence[IO]]], Journals[IO])] = {
    for {
      config <- config.liftTo[IO].toResource
      fences <- Fences.make[IO](config.journal.kafka.producer, config.fencing, ProducerOf.apply1[IO](), Log.empty)
      current <- Ref[IO].of(none[Fence[IO]]).toResource
      fenceOf: FenceOf[IO] = { (_: Key) =>
        current.get.map {
          case Some(fence) => FenceOf.Writer.Fenced(fence)
          case None => FenceOf.Writer.Refused[IO]("no fence acquired")
        }
      }
      headCache <-
        if (headCache)
          HeadCacheOf[IO](HeadCacheMetrics.empty[IO].some).apply(
            config.journal.kafka.consumer,
            eventualJournal,
            config.journal.headCache.config,
          )
        else Resource.pure[IO, HeadCache[IO]](HeadCache.empty[IO])
      consumer = Journals.Consumer.make[IO](config.journal.kafka.consumer, config.journal.pollTimeout)
    } yield {
      val journals = Journals[IO](
        origin = Origin("JournalFencingIntSpec").some,
        producer = producer,
        consumer = consumer,
        eventualJournal = eventualJournal,
        headCache = headCache,
        log = Log.empty[IO],
        conversionMetrics = none,
        refuseShortReplay = true,
        fenceOf = fenceOf,
      )
      (fences, current, journals)
    }
  }

  /**
   * A producer of `id` that is not a fence: it opens a transaction, appends `seqNrs` to `key`, and
   * leaves the transaction to `end`, while the producer is still open. Closing the producer ends an
   * open transaction itself: it aborts it.
   */
  private def openTransaction[A](id: FenceId, key: Key, seqNrs: Int*)(end: KafkaProducer[IO] => IO[A]): IO[A] = {
    val resource = for {
      config <- config.liftTo[IO].toResource
      producerConfig = config
        .journal
        .kafka
        .producer
        .copy(idempotence = true, transactionalId = id.value.some, transactionTimeout = 1.minute)
      kafkaProducer <- ProducerOf.apply1[IO]().apply(producerConfig)
    } yield kafkaProducer
    resource.use { kafkaProducer =>
      val inTransaction: Journals.Producer[IO] = { (record: ProducerRecord[String, ByteVector]) =>
        for {
          metadata <- kafkaProducer.send(record).flatten
          offset <- metadata.offset.liftTo[IO](new IllegalStateException("no offset"))
        } yield PartitionOffset(metadata.topicPartition.partition, offset)
      }
      val append = AppendEvents[IO](Produce[IO](inTransaction, none[Origin]))
      for {
        _ <- kafkaProducer.initTransactions
        _ <- kafkaProducer.beginTransaction
        _ <- append(key, events(seqNrs*), RecordMetadata.empty, Headers.empty)
        a <- end(kafkaProducer)
      } yield a
    }
  }

  "Journal with fences" should {

    for {
      headCache <- List(true, false)
    } {

      val name = s"headCache: $headCache"

      s"lose its writes to a newer fence of the same id, from another pool, $name" in {
        val result = (poolOf(headCache), poolOf(headCache)).tupled.use {
          case ((fencesA, currentA, journalsA), (fencesB, currentB, journalsB)) =>
            for {
              id <- fenceId
              key <- Key.random[IO]("journal")
              fenceA <- fencesA.acquire(id)
              _ <- currentA.set(fenceA.some)
              _ <- journalsA(key).append(events(1, 2, 3))
              seqNrs <- replay(journalsA(key))
              _ = seqNrs shouldEqual List(1, 2, 3)

              fenceB <- fencesB.acquire(id)
              _ <- currentB.set(fenceB.some)
              lost <- journalsA(key).append(events(4)).attempt
              _ = lost.left.toOption.collect { case e: FenceError.Fenced => e.id } shouldEqual id.some
              live <- fenceA.live
              _ = live shouldEqual false

              _ <- journalsB(key).append(events(4, 5))
              seqNrs <- replay(journalsB(key))
              _ = seqNrs shouldEqual List(1, 2, 3, 4, 5)
              _ <- replicated(key)(1, 2, 3, 4, 5)
            } yield {}
        }
        result.run(2.minutes)
      }

      s"never read an aborted transaction, $name" in {
        val result = poolOf(headCache).use {
          case (fences, current, journals) =>
            for {
              id <- fenceId
              key <- Key.random[IO]("journal")
              fence <- fences.acquire(id)
              _ <- current.set(fence.some)
              _ <- journals(key).append(events(1, 2, 3))
              other <- fenceId
              _ <- openTransaction(other, key, 4, 5, 6) { _.abortTransaction }
              _ <- journals(key).append(events(4))
              seqNrs <- replay(journals(key))
              _ = seqNrs shouldEqual List(1, 2, 3, 4)
              _ <- replicated(key)(1, 2, 3, 4)
            } yield {}
        }
        result.run(2.minutes)
      }

      s"end a dead writer's open transaction when the next fence of its id is acquired, $name" in {
        val result = poolOf(headCache).use {
          case (fences, current, journals) =>
            for {
              id <- fenceId
              key <- Key.random[IO]("journal")
              // the dead writer: its transaction stays open, and its producer too, until the next
              // fence of its id is acquired; a producer closed first would abort it itself
              start <- openTransaction(id, key, 1, 2, 3) { _ =>
                for {
                  start <- IO.monotonic
                  fence <- fences.acquire(id)
                  _ <- current.set(fence.some)
                } yield start
              }
              _ <- journals(key).append(events(1))
              seqNrs <- replay(journals(key))
              end <- IO.monotonic
              _ = seqNrs shouldEqual List(1)
              // well within the dead writer's transaction timeout (1 minute)
              _ = (end - start) should be < 30.seconds
              _ <- replicated(key)(1)
            } yield {}
        }
        result.run(2.minutes)
      }

      s"fail a write bound to a fence acquired again on this node before it was sent, $name" in {
        val result = poolOf(headCache).use {
          case (fences, current, journals) =>
            for {
              id <- fenceId
              key <- Key.random[IO]("journal")
              fenceA <- fences.acquire(id)
              _ <- current.set(fenceA.some)
              _ <- journals(key).append(events(1, 2))
              // a write accepted under A, delayed until the owner has taken the id again
              stale = journals(key, FenceOf.Writer.Fenced(fenceA))
              fenceB <- fences.acquire(id)
              _ <- current.set(fenceB.some)
              lost <- stale.append(events(3)).attempt
              _ = lost.left.toOption.collect { case e: FenceError.Fenced => e.id } shouldEqual id.some
              _ <- journals(key).append(events(3))
              seqNrs <- replay(journals(key))
              _ = seqNrs shouldEqual List(1, 2, 3)
              _ <- replicated(key)(1, 2, 3)
            } yield {}
        }
        result.run(2.minutes)
      }

      s"fence out another pool's writer when it takes the id back, though its own fence looks live, $name" in {
        val result = (poolOf(headCache), poolOf(headCache)).tupled.use {
          case ((fencesA, currentA, journalsA), (fencesB, currentB, journalsB)) =>
            for {
              id <- fenceId
              key <- Key.random[IO]("journal")
              fenceA <- fencesA.acquire(id)
              _ <- currentA.set(fenceA.some)
              _ <- journalsA(key).append(events(1))
              fenceB <- fencesB.acquire(id)
              _ <- currentB.set(fenceB.some)
              _ <- journalsB(key).append(events(2))
              // A has not written since B took over: its fence still looks live here
              liveA <- fenceA.live
              _ = liveA shouldEqual true
              fenceA1 <- fencesA.acquire(id)
              _ <- currentA.set(fenceA1.some)
              lost <- journalsB(key).append(events(3)).attempt
              _ = lost.left.toOption.collect { case e: FenceError.Fenced => e.id } shouldEqual id.some
              _ <- journalsA(key).append(events(3))
              seqNrs <- replay(journalsA(key))
              _ = seqNrs shouldEqual List(1, 2, 3)
              _ <- replicated(key)(1, 2, 3)
            } yield {}
        }
        result.run(2.minutes)
      }
    }
  }
}

object JournalFencingIntSpec {
  case object NotYet extends RuntimeException with NoStackTrace
}
