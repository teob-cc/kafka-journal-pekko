package com.evolution.kafka.journal

import cats.data.NonEmptyList as Nel
import cats.effect.IO
import cats.effect.unsafe.implicits.global
import cats.syntax.all.*
import org.scalatest.funsuite.AsyncFunSuite
import org.scalatest.matchers.should.Matchers

/** A journal that cannot write through a fence refuses a fenced or refused writer (CORE-877). */
class JournalsBoundSpec extends AsyncFunSuite with Matchers {
  import TestJsonCodec.instance

  private val key1 = Key(id = "id", topic = "journal")

  private val events = Nel.of(Event[Payload](SeqNr.min, payload = Payload.text("payload").some))

  private val fence: Fence[IO] = new Fence[IO] {
    val id: FenceId = FenceId("fence")
    val producer: Journals.Producer[IO] = _ => IO.never
    val live: IO[Boolean] = IO.pure(true)
  }

  private val journals = Journals.const(Journal.empty[IO])

  test("an unfenced writer writes through the journal") {
    journals(key1, FenceOf.Writer.Unfenced[IO]())
      .append(events)
      .map { _ shouldEqual PartitionOffset.empty }
      .unsafeToFuture()
  }

  test("a fenced writer's appends, deletes and purges are refused, nothing written") {
    val journal = journals(key1, FenceOf.Writer.Fenced(fence))
    val result = for {
      append <- journal.append(events).attempt
      delete <- journal.delete(DeleteTo.max).attempt
      purge <- journal.purge.attempt
      pointer <- journal.pointer
    } yield {
      List(append, delete, purge).map { _.left.toOption.collect { case e: FenceError.Refused => e.key } } shouldEqual
        List.fill(3)(key1.some)
      pointer shouldEqual none
    }
    result.unsafeToFuture()
  }

  test("a refused writer's reason is kept") {
    journals(key1, FenceOf.Writer.Refused[IO]("not the owner"))
      .append(events)
      .attempt
      .map { _.left.toOption.collect { case e: FenceError.Refused => e.reason } shouldEqual "not the owner".some }
      .unsafeToFuture()
  }
}
