package com.evolution.kafka.journal.pekko.persistence

import cats.effect.{IO, Sync}
import cats.syntax.all.*
import com.evolution.kafka.journal.{Fences, Journals}
import com.evolutiongaming.catshelper.FromFuture
import org.apache.pekko.actor.ActorSystem

/**
 * Holder published by the pekko-persistence plugin to the [[ActorSystem]] so direct callers (e.g.
 * components producing `purge` / `mark` actions outside of the pekko-persistence flow) can obtain
 * the same `Journals[IO]` instance the plugin uses for `write` / `replay`.
 *
 * Sharing the instance ensures actions go through the same Kafka producer and are visible to the
 * plugin's own `HeadCache` on subsequent recovery.
 *
 * `fences` are the plugin's fences (CORE-875): a caller that fences its writers acquires them here,
 * and names them to the journal through the plugin's `fenceOf`.
 */
final case class KafkaJournalsRef[F[_]](journals: Journals[F], fences: Fences[F])

object KafkaJournalsRef {

  def actorSystemRef[F[_]: Sync: FromFuture](
    actorSystem: ActorSystem,
  ): F[ActorSystemRef[F, KafkaJournalsRef[IO]]] = {
    for {
      ref <- Sync[F].delay { Extension(actorSystem) }
    } yield ref.fromFuture[F]
  }

  private object Extension extends ActorSystemRef.ExtensionId[KafkaJournalsRef[IO]]
}
