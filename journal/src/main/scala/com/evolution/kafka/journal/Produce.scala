package com.evolution.kafka.journal

import cats.effect.*
import cats.syntax.all.*
import cats.{Applicative, ~>}
import com.evolution.kafka.journal.conversions.ActionToProducerRecord
import com.evolutiongaming.catshelper.ClockHelper.*
import com.evolutiongaming.catshelper.{MonadThrowable, RandomId}
import com.evolutiongaming.skafka.Bytes as _

import java.time.Instant

private[journal] trait Produce[F[_]] {

  def append(
    key: Key,
    range: SeqRange,
    payloadAndType: PayloadAndType,
    metadata: HeaderMetadata,
    headers: Headers,
  ): F[PartitionOffset]

  def delete(key: Key, to: DeleteTo): F[PartitionOffset]

  def purge(key: Key): F[PartitionOffset]

  def mark(key: Key, randomId: RandomId): F[PartitionOffset]
}

private[journal] object Produce {

  def empty[F[_]: Applicative](): Produce[F] = const(PartitionOffset.empty.pure[F])

  def const[F[_]](partitionOffset: F[PartitionOffset]): Produce[F] = {
    class Const
    new Const with Produce[F] {
      def append(
        key: Key,
        range: SeqRange,
        payloadAndType: PayloadAndType,
        metadata: HeaderMetadata,
        headers: Headers,
      ): F[PartitionOffset] = {
        partitionOffset
      }

      def delete(key: Key, to: DeleteTo): F[PartitionOffset] = partitionOffset

      def purge(key: Key): F[PartitionOffset] = partitionOffset

      def mark(key: Key, randomId: RandomId): F[PartitionOffset] = partitionOffset
    }
  }

  def apply[F[_]: MonadThrowable: Clock](
    producer: Journals.Producer[F],
    origin: Option[Origin],
  )(implicit
    actionToProducerRecord: ActionToProducerRecord[F],
  ): Produce[F] = {
    val produceAction = ProduceAction(producer)
    apply(produceAction, origin)
  }

  /**
   * The writes of a journal whose keys may be fenced (CORE-875): `fenceOf` names a key's writer
   * when the journal accepts a write, and `produce` sends it through that writer.
   */
  final case class Fencing[F[_]](fenceOf: FenceOf[F], produce: FenceOf.Writer[F] => Produce[F])

  /**
   * Appends, deletes and purges go through the writer they are bound to: the shared producer, a
   * fence (in its transactions), or nobody ([[FenceError.Refused]]). Markers always go through the
   * shared producer.
   */
  def fencing[F[_]: MonadThrowable: Clock](
    producer: Journals.Producer[F],
    origin: Option[Origin],
    fenceOf: FenceOf[F],
  )(implicit
    actionToProducerRecord: ActionToProducerRecord[F],
  ): Fencing[F] = {
    val shared = ProduceAction(producer)
    val unfenced = apply(shared, shared, origin, Version.current)
    def produce(writer: FenceOf.Writer[F]): Produce[F] = writer match {
      case FenceOf.Writer.Unfenced() =>
        unfenced
      case FenceOf.Writer.Fenced(fence) =>
        apply(ProduceAction(fence.producer), shared, origin, Version.current)
      case FenceOf.Writer.Refused(reason) =>
        val refused: ProduceAction[F] = { (action: Action) =>
          FenceError.Refused(action.key, reason).raiseError[F, PartitionOffset]
        }
        apply(refused, shared, origin, Version.current)
    }
    Fencing(fenceOf, produce)
  }

  def apply[F[_]: MonadThrowable: Clock](
    produceAction: ProduceAction[F],
    origin: Option[Origin],
    version: Version = Version.current,
  ): Produce[F] = apply(produceAction, produceAction, origin, version)

  /**
   * @param marks
   *   produces the markers; `writes` produces everything else
   */
  def apply[F[_]: MonadThrowable: Clock](
    writes: ProduceAction[F],
    marks: ProduceAction[F],
    origin: Option[Origin],
    version: Version,
  ): Produce[F] = {

    // a fence's error stays as it is, so that a caller can tell a fenced write from a failed one
    def adapt(action: Action, produced: F[PartitionOffset]) = {
      produced.adaptError {
        case e: FenceError => e
        case e =>
          JournalError(s"failed to produce $action", e)
      }
    }

    def send(action: Action) = adapt(action, writes(action))

    def sendMark(action: Action) = adapt(action, marks(action))

    class Main
    new Main with Produce[F] {

      def append(
        key: Key,
        range: SeqRange,
        payloadAndType: PayloadAndType,
        metadata: HeaderMetadata,
        headers: Headers,
      ): F[PartitionOffset] = {

        def actionOf(timestamp: Instant) = {
          Action.Append(
            key,
            timestamp,
            ActionHeader.Append(
              range = range,
              origin = origin,
              version = version.some,
              payloadType = payloadAndType.payloadType,
              metadata = metadata,
            ),
            payloadAndType.payload,
            headers,
          )
        }

        for {
          timestamp <- Clock[F].instant
          action = actionOf(timestamp)
          result <- send(action)
        } yield result
      }

      def delete(key: Key, to: DeleteTo): F[PartitionOffset] = {
        for {
          timestamp <- Clock[F].instant
          action = Action.Delete(key, timestamp, to, origin, version.some)
          result <- send(action)
        } yield result
      }

      def purge(key: Key): F[PartitionOffset] = {
        for {
          timestamp <- Clock[F].instant
          action = Action.Purge(key, timestamp, origin, version.some)
          result <- send(action)
        } yield result
      }

      def mark(key: Key, randomId: RandomId): F[PartitionOffset] = {
        for {
          timestamp <- Clock[F].instant
          id = randomId.value
          action = Action.Mark(key, timestamp, id, origin, version.some)
          result <- sendMark(action)
        } yield result
      }
    }
  }

  private sealed abstract class MapK

  implicit class ProduceOps[F[_]](val self: Produce[F]) extends AnyVal {

    def mapK[G[_]](f: F ~> G): Produce[G] = new MapK with Produce[G] {

      def append(
        key: Key,
        range: SeqRange,
        payloadAndType: PayloadAndType,
        metadata: HeaderMetadata,
        headers: Headers,
      ): G[PartitionOffset] = {
        f(self.append(key, range, payloadAndType, metadata, headers))
      }

      def delete(key: Key, to: DeleteTo): G[PartitionOffset] = f(self.delete(key, to))

      def purge(key: Key): G[PartitionOffset] = f(self.purge(key))

      def mark(key: Key, randomId: RandomId): G[PartitionOffset] = f(self.mark(key, randomId))
    }
  }
}
