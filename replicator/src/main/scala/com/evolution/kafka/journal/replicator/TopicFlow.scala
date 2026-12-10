package com.evolution.kafka.journal.replicator

import cats.data.{NonEmptyList as Nel, NonEmptyMap as Nem, NonEmptySet as Nes}
import cats.syntax.all.*
import cats.{Applicative, ~>}
import com.evolution.kafka.journal.ConsRecord
import com.evolutiongaming.skafka.{Offset, Partition}

private[journal] trait TopicFlow[F[_]] {

  /**
   * @param logStart
   *   the offset each assigned partition's log starts at, as far as it is known
   * @param committed
   *   the offset each assigned partition's consumer group committed, as far as it is known: the
   *   position past the replicated records, and past the transaction markers and aborted records
   *   after them
   */
  def assign(partitions: Nes[Partition], logStart: Map[Partition, Offset], committed: Map[Partition, Offset]): F[Unit]

  def apply(records: Nem[Partition, Nel[ConsRecord]]): F[Map[Partition, Offset]]

  def revoke(partitions: Nes[Partition]): F[Unit]

  def lose(partitions: Nes[Partition]): F[Unit]
}

private[journal] object TopicFlow {

  def empty[F[_]: Applicative]: TopicFlow[F] = new TopicFlow[F] {

    def assign(
      partitions: Nes[Partition],
      logStart: Map[Partition, Offset],
      committed: Map[Partition, Offset],
    ): F[Unit] = ().pure[F]

    def apply(records: Nem[Partition, Nel[ConsRecord]]): F[Map[Partition, Offset]] =
      Map.empty[Partition, Offset].pure[F]

    def revoke(partitions: Nes[Partition]): F[Unit] = ().pure[F]

    def lose(partitions: Nes[Partition]): F[Unit] = ().pure[F]
  }

  implicit class TopicFlowOps[F[_]](val self: TopicFlow[F]) extends AnyVal {

    def mapK[G[_]](f: F ~> G): TopicFlow[G] = new TopicFlow[G] {

      def assign(
        partitions: Nes[Partition],
        logStart: Map[Partition, Offset],
        committed: Map[Partition, Offset],
      ): G[Unit] = {
        f(self.assign(partitions, logStart, committed))
      }

      def apply(records: Nem[Partition, Nel[ConsRecord]]): G[Map[Partition, Offset]] = f(self(records))

      def revoke(partitions: Nes[Partition]): G[Unit] = f(self.revoke(partitions))

      def lose(partitions: Nes[Partition]): G[Unit] = f(self.lose(partitions))
    }
  }
}
