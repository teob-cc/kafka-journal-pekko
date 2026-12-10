package com.evolution.kafka.journal.replicator

import cats.effect.unsafe.implicits.global
import cats.effect.{IO, Ref}
import cats.syntax.all.*
import com.evolutiongaming.catshelper.ParallelHelper.*
import org.scalatest.funsuite.AsyncFunSuite
import org.scalatest.matchers.should.Matchers

import scala.concurrent.duration.*
import scala.util.control.NoStackTrace

class ParSettledSpec extends AsyncFunSuite with Matchers {

  private object Failed extends RuntimeException("failed") with NoStackTrace

  // key 1 fails early, key 2 finishes later and records that it did
  private def run(fold: Map[Int, FiniteDuration] => ((Int, FiniteDuration) => IO[Int]) => IO[Int]) = {
    for {
      finished <- Ref[IO].of(false)
      result <- fold(Map(1 -> 10.millis, 2 -> 200.millis)) { (key, delay) =>
        if (key == 1) IO.sleep(delay) *> IO.raiseError[Int](Failed)
        else IO.sleep(delay) *> finished.set(true).as(1)
      }.attempt
      finished <- finished.get
    } yield (result, finished)
  }

  test("a failing entry lets the others finish, then the fold fails") {
    run(values => f => ParSettled.parFoldMap1(values)(f))
      .map { _ shouldEqual ((Failed.asLeft[Int], true)) }
      .unsafeToFuture()
  }

  test("the plain parallel fold cancels the others: the reason ParSettled exists") {
    run(values => f => values.parFoldMap1(f))
      .map { _ shouldEqual ((Failed.asLeft[Int], false)) }
      .unsafeToFuture()
  }

  test("the results of all entries are combined") {
    ParSettled
      .parFoldMap1(Map(1 -> 1, 2 -> 2, 3 -> 3)) { (_, value) => IO.pure(value) }
      .map { _ shouldEqual 6 }
      .unsafeToFuture()
  }
}
