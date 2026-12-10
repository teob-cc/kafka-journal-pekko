package com.evolution.kafka.journal.replicator

import cats.Monad
import cats.data.NonEmptyList as Nel
import cats.syntax.all.*
import com.evolution.kafka.journal.{ConsRecord, KafkaConsumer}
import com.evolutiongaming.skafka.*
import com.evolutiongaming.skafka.consumer.RebalanceListener1
import com.evolutiongaming.sstream.Stream
import scodec.bits.ByteVector

import scala.concurrent.duration.*

private[journal] trait TopicConsumer[F[_]] {

  def subscribe(listener: RebalanceListener1[F]): F[Unit]

  def poll: Stream[F, Map[Partition, Nel[ConsRecord]]]

  /**
   * The offset of the partition's next record: past the records polled, and past the transaction
   * markers and aborted records skipped after them (CORE-877)
   */
  def position(partition: Partition): F[Offset]

  def commit: TopicCommit[F]
}

private[journal] object TopicConsumer {

  def apply[F[_]: Monad](
    topic: Topic,
    pollTimeout: FiniteDuration,
    commit: TopicCommit[F],
    consumer: KafkaConsumer[F, String, ByteVector],
  ): TopicConsumer[F] = {

    val commit1 = commit

    new TopicConsumer[F] {

      def subscribe(listener: RebalanceListener1[F]): F[Unit] = {
        consumer.subscribe(topic, listener)
      }

      val poll: Stream[F, Map[Partition, Nel[ConsRecord]]] = {
        val records = for {
          records <- consumer.poll(pollTimeout)
        } yield
          for {
            (partition, records) <- records.values
          } yield {
            (partition.partition, records)
          }
        Stream.repeat(records)
      }

      def position(partition: Partition): F[Offset] = {
        consumer.position(TopicPartition(topic, partition))
      }

      def commit: TopicCommit[F] = commit1
    }
  }
}
