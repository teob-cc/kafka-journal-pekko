package com.evolution.kafka.journal.replicator

import cats.data.NonEmptySet as Nes
import cats.effect.Resource
import cats.syntax.all.*
import com.evolutiongaming.catshelper.DataHelper.*
import com.evolutiongaming.catshelper.{BracketThrowable, Log}
import com.evolutiongaming.random.Random
import com.evolutiongaming.retry.{OnError, Retry, Sleep, Strategy}
import com.evolutiongaming.skafka.*
import com.evolutiongaming.skafka.consumer.RebalanceCallback.syntax.*
import com.evolutiongaming.skafka.consumer.{RebalanceCallback, RebalanceListener1}

import scala.concurrent.duration.*

/**
 * Consumes a topic and replicates its records into the eventual store.
 *
 * By design there is no skip or dead-letter path. The replicator must preserve the exact order and
 * completeness of the journal, so no record may ever be dropped. A record that cannot be processed
 * (for example a corrupt or unparseable one) therefore intentionally stalls replication of its
 * topic — the poll is retried with backoff and offsets are not advanced past it — until the
 * underlying cause is resolved. This stalling is the expected behaviour, not a bug: skipping the
 * record would silently diverge the replica from the source journal.
 */
private[journal] object ConsumeTopic {

  def apply[F[_]: BracketThrowable: Sleep](
    topic: Topic,
    consumer: Resource[F, TopicConsumer[F]],
    topicFlowOf: TopicFlowOf[F],
    log: Log[F],
  ): F[Unit] = {
    for {
      random <- Random.State.fromClock[F]()
      strategy = Strategy
        .exponential(100.millis)
        .jitter(random)
        .limit(1.minute)
        .resetAfter(5.minutes)
      onError = OnError.fromLog(log)
      retry = Retry(strategy, onError)
      result <- apply(topic, consumer, topicFlowOf, log, retry)
    } yield result
  }

  def apply[F[_]: BracketThrowable](
    topic: Topic,
    consumer: Resource[F, TopicConsumer[F]],
    topicFlowOf: TopicFlowOf[F],
    log: Log[F],
    retry: Retry[F],
  ): F[Unit] = {

    def rebalanceListenerOf(topicFlow: TopicFlow[F], topicCommit: TopicCommit[F]): RebalanceListener1[F] = {
      new RebalanceListener1[F] {

        def onPartitionsAssigned(partitions: Nes[TopicPartition]): RebalanceCallback[F, Unit] = {
          val partitions1 = partitions.map { _.partition }
          val logStart = RebalanceCallback
            .api[F]
            .beginningOffsets(partitions)
            .map { offsets => offsets.map { case (partition, offset) => (partition.partition, offset) } }
            .handleErrorWith { e =>
              log
                .warn(
                  s"cannot compare the replicated offsets with the log start of ${ partitions1.mkString_(",") }: $e",
                )
                .lift
                .map { _ => Map.empty[Partition, Offset] }
            }
          val committed = RebalanceCallback
            .api[F]
            .committed(partitions)
            .map { offsets => offsets.map { case (partition, offset) => (partition.partition, offset.offset) } }
            .handleErrorWith { e =>
              log
                .warn(s"cannot read the committed offsets of ${ partitions1.mkString_(",") }: $e")
                .lift
                .map { _ => Map.empty[Partition, Offset] }
            }
          for {
            logStart <- logStart
            committed <- committed
            _ <- topicFlow.assign(partitions1, logStart, committed).lift
            _ <- topicCommit.onPartitionsAssigned(partitions1)
          } yield {}
        }

        def onPartitionsRevoked(partitions: Nes[TopicPartition]): RebalanceCallback[F, Unit] = {
          val partitions1 = partitions.map { _.partition }
          topicFlow.revoke(partitions1).lift >> topicCommit.onPartitionsRevoked(partitions1)
        }

        def onPartitionsLost(partitions: Nes[TopicPartition]): RebalanceCallback[F, Unit] = {
          val partitions1 = partitions.map { _.partition }
          topicFlow.lose(partitions1).lift >> topicCommit.onPartitionsLost(partitions1)
        }
      }
    }

    /*
     * The consumer's position after a poll is past the records replicated, and past the transaction
     * markers and aborted records that follow them, which a `read_committed` consumer never returns.
     * Committing it, not the offset after the last record, records that progress, so that a log
     * start moved past a marker is not taken for records lost (CORE-877).
     */
    def positions(consumer: TopicConsumer[F], offsets: Map[Partition, Offset]): F[Map[Partition, Offset]] = {
      offsets
        .toList
        .traverse {
          case (partition, offset) =>
            consumer
              .position(partition)
              .map { position => (partition, position max offset) }
              .handleError { _ => (partition, offset) }
        }
        .map { _.toMap }
    }

    retry {
      (consumer, topicFlowOf(topic))
        .tupled
        .use {
          case (consumer, topicFlow) =>
            val listener = rebalanceListenerOf(topicFlow, consumer.commit)
            def commit(offsets: Map[Partition, Offset]): F[Unit] = {
              offsets.toNem.traverse_ { offsets =>
                consumer
                  .commit(offsets)
                  .handleErrorWith { e => log.error(s"commit failed for $offsets: $e", e) }
              }
            }

            /*
             * A poll can move a partition's position past a transaction marker, or aborted records,
             * and return none of its records: the marker follows the last records committed, in the
             * same fetch or the next. The partitions committed by the last poll are checked once more,
             * and their position committed if it moved (CORE-877).
             */
            def moved(pending: Map[Partition, Offset]): F[Map[Partition, Offset]] = {
              pending
                .toList
                .traverseFilter {
                  case (partition, offset) =>
                    consumer
                      .position(partition)
                      .map { position => if (position > offset) (partition, position).some else none }
                      .handleError { _ => none }
                }
                .map { _.toMap }
            }

            for {
              _ <- consumer.subscribe(listener)
              a <- consumer
                .poll
                .foldM(Map.empty[Partition, Offset]) { (pending, records) =>
                  for {
                    replicated <- records.toNem.fold(Map.empty[Partition, Offset].pure[F]) { records =>
                      topicFlow(records).flatMap { positions(consumer, _) }
                    }
                    moved <- moved(pending -- replicated.keySet)
                    committed = replicated ++ moved
                    _ <- commit(committed)
                  } yield committed
                }
                .void
            } yield a
        }
    }
  }
}
