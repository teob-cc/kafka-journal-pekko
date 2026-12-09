package com.evolution.kafka.journal.util

import cats.syntax.all.*
import cats.{Applicative, ApplicativeThrow, Hash}
import com.evolutiongaming.catshelper.ApplicativeThrowable
import com.evolutiongaming.skafka
import com.evolutiongaming.skafka.{Bytes, Offset, Partition, Topic}
import scodec.bits.ByteVector

// TODO move to skafka & scassandra
object SkafkaHelper {

  implicit class ConsumerConfigOps(val self: skafka.consumer.ConsumerConfig) extends AnyVal {

    /**
     * Reads committed records only: records of a transaction that a fenced writer never committed
     * are skipped, as are the transactions' commit markers, which leave holes in the offsets
     * (CORE-875). Without transactions on a topic it reads exactly what `read_uncommitted` does.
     */
    def readCommitted: skafka.consumer.ConsumerConfig =
      self.copy(isolationLevel = skafka.consumer.IsolationLevel.ReadCommitted)
  }

  implicit def skafkaFromBytes[F[_]: Applicative]: skafka.FromBytes[F, ByteVector] = { (a: Bytes, _: Topic) =>
    ByteVector.view(a).pure[F]
  }

  implicit def skafkaToBytes[F[_]: Applicative]: skafka.ToBytes[F, ByteVector] = { (a: ByteVector, _: Topic) =>
    a.toArray.pure[F]
  }

  implicit class OffsetOps(val self: Offset) extends AnyVal {

    def inc[F[_]: ApplicativeThrowable]: F[Offset] = Offset.of[F](self.value + 1)

    def dec[F[_]: ApplicativeThrowable]: F[Offset] = Offset.of[F](self.value - 1)
  }

  implicit val hashPartition: Hash[Partition] = Hash.by { _.value }

  implicit class PartitionOps(val self: Partition) extends AnyVal {
    def inc[F[_]: ApplicativeThrow]: F[Partition] = Partition.of[F](self.value + 1)
  }
}
