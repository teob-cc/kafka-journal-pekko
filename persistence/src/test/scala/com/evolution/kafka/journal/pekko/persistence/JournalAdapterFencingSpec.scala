package com.evolution.kafka.journal.pekko.persistence

import cats.data.NonEmptyList as Nel
import cats.effect.unsafe.implicits.global
import cats.effect.{Deferred, IO, Ref}
import cats.syntax.all.*
import com.evolution.kafka.journal.*
import com.evolution.kafka.journal.conversions.{KafkaRead, KafkaWrite}
import com.evolution.kafka.journal.eventual.EventualRead
import com.evolutiongaming.sstream.Stream
import org.apache.pekko.persistence.{AtomicWrite, PersistentRepr}
import org.scalatest.funsuite.AsyncFunSuite
import org.scalatest.matchers.should.Matchers

import scala.concurrent.duration.*

/**
 * A write is bound to the writer `fenceOf` names when the write reaches the adapter (CORE-877): a
 * fence acquired while the write is still being serialized, or between its batches, does not take
 * it over.
 */
class JournalAdapterFencingSpec extends AsyncFunSuite with Matchers {
  import JournalAdapterFencingSpec.*
  import TestJsonCodec.instance

  private val persistenceId = "id"
  private val persistentRepr = PersistentRepr(None, sequenceNr = 1L, persistenceId = persistenceId)
  private val event = Event[Payload](SeqNr.min, payload = Payload.text("payload").some)

  /** Fences that are only names: the fake journals record the writer each append went through */
  private def fenceOf(name: String): FenceOf.Writer[IO] = {
    FenceOf
      .Writer
      .Fenced(new Fence[IO] {
        val id: FenceId = FenceId(name)
        val producer: Journals.Producer[IO] = _ => IO.never
        val live: IO[Boolean] = IO.pure(true)
      })
  }

  private def nameOf(writer: FenceOf.Writer[IO]): String = writer match {
    case FenceOf.Writer.Fenced(fence) => fence.id.value
    case FenceOf.Writer.Unfenced() => "unfenced"
    case FenceOf.Writer.Refused(reason) => s"refused: $reason"
  }

  private def journalsOf(writes: Ref[IO, List[String]]): Journals[IO] = new Journals[IO] {

    def apply(key: Key): Journal[IO] = journalOf("unbound")

    override def apply(key: Key, writer: FenceOf.Writer[IO]): Journal[IO] = journalOf(nameOf(writer))

    private def journalOf(name: String): Journal[IO] = {
      val empty = Journal.empty[IO]
      new Journal[IO] {
        def append[A](
          events: Nel[Event[A]],
          metadata: RecordMetadata,
          headers: Headers,
        )(implicit
          kafkaWrite: KafkaWrite[IO, A],
        ): IO[PartitionOffset] = writes.update { s"append $name" :: _ }.as(PartitionOffset.empty)

        def read[A](
          from: SeqNr,
        )(implicit
          kafkaRead: KafkaRead[IO, A],
          eventualRead: EventualRead[IO, A],
        ): Stream[IO, EventRecord[A]] = empty.read[A](from)

        def pointer: IO[Option[SeqNr]] = empty.pointer

        def delete(to: DeleteTo): IO[Option[PartitionOffset]] =
          writes.update { s"delete $name" :: _ }.as(none[PartitionOffset])

        def purge: IO[Option[PartitionOffset]] = empty.purge

        def mark(id: String): IO[PartitionOffset] = empty.mark(id)
      }
    }
  }

  /** Serializes after `gate` opens, telling `started` first */
  private def serializerOf(started: Deferred[IO, Unit], gate: Deferred[IO, Unit]) = new EventSerializer[IO, Payload] {
    def toEvent(persistentRepr: PersistentRepr): IO[Event[Payload]] =
      started.complete(()).void *> gate.get.as(event)

    def toPersistentRepr(persistenceId: PersistenceId, event: Event[Payload]): IO[PersistentRepr] =
      IO.pure(persistentRepr)
  }

  private def adapterOf(
    writes: Ref[IO, List[String]],
    current: Ref[IO, FenceOf.Writer[IO]],
    serializer: EventSerializer[IO, Payload],
    batching: Batching[IO],
  ) = {
    JournalAdapter[IO, Payload](
      journals = journalsOf(writes),
      toKey = ToKey.default[IO],
      serializer = serializer,
      journalReadWrite = JournalReadWrite.of[IO, Payload],
      appendMetadataOf = AppendMetadataOf.empty[IO],
      fenceOf = (_: Key) => current.get,
      batching = batching,
    )
  }

  test("a write goes through the fence it reached the adapter under, not one acquired while it serializes") {
    val result = for {
      writes <- Ref[IO].of(List.empty[String])
      current <- Ref[IO].of(fenceOf("a"))
      started <- Deferred[IO, Unit]
      gate <- Deferred[IO, Unit]
      adapter = adapterOf(writes, current, serializerOf(started, gate), Batching.all[IO])
      write <- adapter.write(List(AtomicWrite(List(persistentRepr)))).start
      _ <- started.get
      _ <- current.set(fenceOf("b"))
      _ <- gate.complete(())
      _ <- write.joinWithNever
      writes <- writes.get
    } yield {
      writes shouldEqual List("append a")
    }
    result.timeout(5.seconds).unsafeToFuture()
  }

  test("every batch of a write goes through the fence the write reached the adapter under") {
    val result = for {
      writes <- Ref[IO].of(List.empty[String])
      current <- Ref[IO].of(fenceOf("a"))
      started <- Deferred[IO, Unit]
      gate <- Deferred[IO, Unit]
      adapter = adapterOf(writes, current, serializerOf(started, gate), Batching.disabled[IO])
      aws = List(AtomicWrite(List(persistentRepr)), AtomicWrite(List(persistentRepr)))
      write <- adapter.write(aws).start
      _ <- started.get
      _ <- current.set(fenceOf("b"))
      _ <- gate.complete(())
      _ <- write.joinWithNever
      writes <- writes.get
    } yield {
      writes shouldEqual List("append a", "append a")
    }
    result.timeout(5.seconds).unsafeToFuture()
  }

  test("a delete goes through the fence current when it reaches the adapter") {
    val result = for {
      writes <- Ref[IO].of(List.empty[String])
      current <- Ref[IO].of(fenceOf("a"))
      opened <- Deferred[IO, Unit]
      _ <- opened.complete(())
      adapter = adapterOf(writes, current, serializerOf(opened, opened), Batching.all[IO])
      _ <- adapter.delete(persistenceId, DeleteTo.max)
      writes <- writes.get
    } yield {
      writes shouldEqual List("delete a")
    }
    result.timeout(5.seconds).unsafeToFuture()
  }
}

object JournalAdapterFencingSpec
