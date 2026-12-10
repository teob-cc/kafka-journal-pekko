package com.evolution.kafka.journal.replicator

import com.evolutiongaming.skafka.Offset
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class TopicReplicatorLostSpec extends AnyFunSuite with Matchers {

  private def offset(value: Long) = Offset.unsafe(value)

  test("a log start past the replicated offset counts the records in between as lost") {
    TopicReplicator.lost(offset(100).some, none, offset(105)) shouldEqual 4L
  }

  test("a log start past a commit marker after the replicated records loses nothing") {
    // data up to 100, the transaction's commit marker at 101, the consumer's position at 102
    TopicReplicator.lost(offset(100).some, offset(102).some, offset(102)) shouldEqual 0L
  }

  test("the records past the committed position still count") {
    TopicReplicator.lost(offset(100).some, offset(102).some, offset(110)) shouldEqual 8L
  }

  test("nothing replicated, nothing committed: everything below the log start is lost") {
    TopicReplicator.lost(none, none, offset(3)) shouldEqual 3L
  }

  test("a log start at or below the progress loses nothing") {
    TopicReplicator.lost(offset(100).some, none, offset(50)) shouldEqual 0L
  }

  private def none = Option.empty[Offset]

  extension (a: Offset) private def some = Option(a)
}
