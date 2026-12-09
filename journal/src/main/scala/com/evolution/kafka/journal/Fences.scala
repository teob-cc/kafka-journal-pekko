package com.evolution.kafka.journal

import cats.effect.*
import cats.effect.std.{Queue, Semaphore}
import cats.effect.syntax.all.*
import cats.syntax.all.*
import cats.Applicative
import com.evolution.kafka.journal.util.SkafkaHelper.*
import com.evolutiongaming.catshelper.{FromTry, Log}
import com.evolutiongaming.skafka.producer.{Producer, ProducerConfig, ProducerOf, ProducerRecord, RecordMetadata}
import org.apache.kafka.common.errors as kafka
import scodec.bits.ByteVector

import scala.concurrent.duration.*

/**
 * The `transactional.id` of one fence: one writer at a time, across every node (CORE-875).
 *
 * A caller picks the ids: TEOB uses one per shard of a fenced category. The ids of different
 * services or environments sharing brokers must differ, or they fence each other.
 */
final case class FenceId(value: String) {
  override def toString: String = value
}

/**
 * Why a fenced write failed. None of them is retried here: the writer of a failed write stops, and
 * its next incarnation acquires a fence and recovers.
 */
sealed abstract class FenceError(msg: String, cause: Option[Throwable])
    extends RuntimeException(msg, cause.orNull)

object FenceError {

  /**
   * The fence is gone: another producer of the same id took over (here or on another node), the
   * fence was replaced or released, or its producer failed for good. The write did not land.
   */
  final case class Fenced(id: FenceId, cause: Option[Throwable])
      extends FenceError(s"fence $id is gone, the write did not land", cause)

  /**
   * The commit's outcome is unknown: the write may have landed. The fence is gone; a new fence of
   * the id waits for the transaction to end, so a recovery after it reads what is true.
   */
  final case class Uncertain(id: FenceId, cause: Throwable)
      extends FenceError(s"fence $id: the outcome of the commit is unknown", cause.some)

  /** The transaction was aborted; the write did not land, and the fence stays live. */
  final case class Aborted(id: FenceId, cause: Throwable)
      extends FenceError(s"fence $id: the transaction was aborted, the write did not land", cause.some)

  /** A key whose writes must be fenced has no fence to write through. Nothing was sent. */
  final case class Refused(key: Key, reason: String)
      extends FenceError(s"$key: write refused, no fence: $reason", None)
}

/** One writer's fence: its producer sends inside the fence's transactions. */
trait Fence[F[_]] {

  def id: FenceId

  /**
   * Sends a record in a transaction of this fence and completes once that transaction has
   * committed. Fails with a [[FenceError]] when the fence is gone or the transaction failed.
   */
  def producer: Journals.Producer[F]

  /** Whether the fence is still live: not taken over, replaced, released or failed. */
  def live: F[Boolean]
}

/**
 * Who writes a key's actions: the shared producer, a fence, or nobody.
 *
 * The journal asks it for every append, delete and purge. Markers always go through the shared
 * producer: they are not writes of the entity.
 */
trait FenceOf[F[_]] {

  def apply(key: Key): F[FenceOf.Writer[F]]
}

object FenceOf {

  sealed trait Writer[F[_]]

  object Writer {

    /** Today's path: the shared idempotent producer, no transaction. */
    final case class Unfenced[F[_]]() extends Writer[F]

    final case class Fenced[F[_]](fence: Fence[F]) extends Writer[F]

    /** The write fails with [[FenceError.Refused]] before anything is sent. */
    final case class Refused[F[_]](reason: String) extends Writer[F]
  }

  def unfenced[F[_]: Applicative]: FenceOf[F] = { (_: Key) => (Writer.Unfenced[F](): Writer[F]).pure[F] }
}

/**
 * @param commitWindow
 *   how long a fence waits after a write for more before it begins the transaction; zero begins at
 *   once, and still takes every write that queued meanwhile into the same transaction
 * @param transactionTimeout
 *   the producer's `transaction.timeout.ms`, also its `max.block.ms`: how long an open
 *   transaction of a dead writer holds `read_committed` readers at most
 * @param bufferMemory
 *   the producer's `buffer.memory`, per fence
 */
final case class FencesConfig(
  commitWindow: FiniteDuration = Duration.Zero,
  transactionTimeout: FiniteDuration = 10.seconds,
  bufferMemory: Long = 4L * 1024 * 1024,
)

object FencesConfig {
  val default: FencesConfig = FencesConfig()
}

/** The fences of this node, one per id at most. */
trait Fences[F[_]] {

  /**
   * The live fence of `id` on this node, or, when there is none (never acquired, released or gone),
   * a new one: a producer with `transactional.id = id` whose `initTransactions` fences every earlier
   * producer of `id`, here or on another node, and ends its open transaction. Returns once that is
   * done.
   */
  def acquire(id: FenceId): F[Fence[F]]

  /**
   * A new fence of `id`, always: a live one is released first, and from then on fails every write
   * with [[FenceError.Fenced]].
   */
  def renew(id: FenceId): F[Fence[F]]

  /** Releases the fence of `id`: it fails every write from now on, and its producer is closed. */
  def release(id: FenceId): F[Unit]
}

object Fences {

  def empty[F[_]: Sync]: Fences[F] = {
    class Empty
    new Empty with Fences[F] {
      def acquire(id: FenceId): F[Fence[F]] = unsupported(id)
      def renew(id: FenceId): F[Fence[F]] = unsupported(id)
      def release(id: FenceId): F[Unit] = ().pure[F]
      private def unsupported(id: FenceId): F[Fence[F]] =
        new IllegalStateException(s"fence $id: fencing is not set up").raiseError[F, Fence[F]]
    }
  }

  /**
   * @param producerConfig
   *   the journal's producer settings; each fence's producer takes them with its own
   *   `transactional.id`, client id, transaction timeout and buffer
   */
  def make[F[_]: Async: FromTry](
    producerConfig: ProducerConfig,
    config: FencesConfig,
    producerOf: ProducerOf[F],
    log: Log[F],
  ): Resource[F, Fences[F]] = {

    final case class Entry(fence: FenceImpl[F], release: F[Unit])

    def producerConfigOf(id: FenceId): ProducerConfig = {
      val clientId = producerConfig.common.clientId.getOrElse("journal")
      producerConfig.copy(
        common = producerConfig.common.copy(clientId = s"$clientId-${ id.value }".some),
        acks = com.evolutiongaming.skafka.producer.Acks.All,
        idempotence = true,
        transactionalId = id.value.some,
        transactionTimeout = config.transactionTimeout,
        maxBlock = config.transactionTimeout,
        bufferMemory = config.bufferMemory,
      )
    }

    for {
      entries <- Resource.make(Ref[F].of(Map.empty[FenceId, Entry])) { entries =>
        entries.getAndSet(Map.empty).flatMap { _.values.toList.traverse_ { _.release } }
      }
      locks <- Ref[F].of(Map.empty[FenceId, Semaphore[F]]).toResource
    } yield {

      def lockOf(id: FenceId): F[Semaphore[F]] = {
        Semaphore[F](1).flatMap { created =>
          locks.modify { locks =>
            locks.get(id) match {
              case Some(lock) => (locks, lock)
              case None => (locks.updated(id, created), created)
            }
          }
        }
      }

      def locked[A](id: FenceId)(fa: F[A]): F[A] = lockOf(id).flatMap { _.permit.use { _ => fa } }

      def releaseEntry(id: FenceId): F[Unit] = {
        entries
          .modify { entries => (entries - id, entries.get(id)) }
          .flatMap { _.traverse_ { _.release } }
      }

      def create(id: FenceId): F[Fence[F]] = {
        for {
          _ <- releaseEntry(id)
          start <- Clock[F].monotonic
          allocated <- FenceImpl.make(id, producerConfigOf(id), config, producerOf, log).allocated
          (fence, release) = allocated
          _ <- entries.update { _.updated(id, Entry(fence, release)) }
          end <- Clock[F].monotonic
          _ <- log.info(s"fence $id acquired in ${ (end - start).toMillis }ms")
        } yield fence
      }

      class Main
      new Main with Fences[F] {

        def acquire(id: FenceId): F[Fence[F]] = locked(id) {
          entries.get.map { _.get(id) }.flatMap {
            case Some(entry) =>
              entry.fence.live.ifM(entry.fence.pure[F].widen[Fence[F]], create(id))
            case None =>
              create(id)
          }
        }

        def renew(id: FenceId): F[Fence[F]] = locked(id) { create(id) }

        def release(id: FenceId): F[Unit] = locked(id) { releaseEntry(id) }
      }
    }
  }

  private[journal] sealed trait Status

  private[journal] object Status {
    case object Live extends Status
    final case class Gone(error: FenceError) extends Status
  }

  private[journal] final case class Pending[F[_]](
    record: ProducerRecord[String, ByteVector],
    result: Deferred[F, Either[Throwable, PartitionOffset]],
  )

  /** How a failed transaction ends the fence, if it does. */
  private[journal] sealed trait Failure

  private[journal] object Failure {
    case object Fatal extends Failure
    case object Uncertain extends Failure
    case object Abortable extends Failure

    private def causes(e: Throwable): List[Throwable] =
      List.unfold(Option(e)) { _.map { e => (e, Option(e.getCause).filterNot { _ eq e }) } }.take(10)

    def of(e: Throwable): Failure = {
      val all = causes(e)
      def any(p: Throwable => Boolean) = all.exists(p)
      if (any {
          case _: kafka.ProducerFencedException => true
          case _: kafka.InvalidProducerEpochException => true
          case _: kafka.TransactionalIdAuthorizationException => true
          case _: kafka.AuthorizationException => true
          case _: kafka.UnsupportedVersionException => true
          case _: kafka.OutOfOrderSequenceException => true
          case _: IllegalStateException => true
          case _ => false
        })
        Fatal
      else if (any {
          case _: kafka.TimeoutException => true
          case _: kafka.InterruptException => true
          case _: InterruptedException => true
          case _ => false
        })
        Uncertain
      else Abortable
    }
  }

  private[journal] final class FenceImpl[F[_]: Async: FromTry](
    val id: FenceId,
    kafkaProducer: Producer[F],
    status: Ref[F, Status],
    queue: Queue[F, Pending[F]],
  ) extends Fence[F] {

    def live: F[Boolean] = status.get.map { _ == Status.Live }

    private def gone: F[Option[FenceError]] = status.get.map {
      case Status.Live => none
      case Status.Gone(e) => e.some
    }

    val producer: Journals.Producer[F] = { (record: ProducerRecord[String, ByteVector]) =>
      gone.flatMap {
        case Some(e) =>
          e.raiseError[F, PartitionOffset]
        case None =>
          for {
            result <- Deferred[F, Either[Throwable, PartitionOffset]]
            _ <- queue.offer(Pending(record, result))
            // gone in the meantime: the worker may already have drained the queue
            _ <- gone.flatMap { _.traverse_ { e => result.complete(e.asLeft).void } }
            offset <- result.get.rethrow
          } yield offset
      }
    }

    private[journal] def end(error: FenceError): F[Unit] = {
      for {
        _ <- status.update {
          case Status.Live => Status.Gone(error)
          case gone => gone
        }
        error <- gone.map { _.getOrElse(error) }
        pending <- queue.tryTakeN(none)
        _ <- pending.traverse_ { _.result.complete(error.asLeft) }
      } yield ()
    }

    private def offsetOf(metadata: RecordMetadata): F[PartitionOffset] = {
      metadata
        .offset
        .fold {
          JournalError(s"fence $id: metadata.offset is missing").raiseError[F, PartitionOffset]
        } { offset =>
          PartitionOffset(metadata.topicPartition.partition, offset).pure[F]
        }
    }

    private def commit: F[Unit] = {
      kafkaProducer
        .commitTransaction
        .handleErrorWith { e =>
          // a commit that timed out may be retried, and either ends it or times out again
          if (Failure.of(e) == Failure.Uncertain) kafkaProducer.commitTransaction else e.raiseError[F, Unit]
        }
    }

    private[journal] def transaction(batch: List[Pending[F]]): F[Unit] = {
      val attempt = for {
        _ <- kafkaProducer.beginTransaction
        acks <- batch.traverse { pending => kafkaProducer.send(pending.record) }
        _ <- commit
        offsets <- acks.traverse { _.flatMap(offsetOf) }
      } yield offsets

      attempt.attempt.flatMap {
        case Right(offsets) =>
          batch.zip(offsets).traverse_ { case (pending, offset) => pending.result.complete(offset.asRight) }
        case Left(e) =>
          def failAll(error: FenceError) = batch.traverse_ { _.result.complete(error.asLeft) }
          Failure.of(e) match {
            case Failure.Fatal =>
              val error = FenceError.Fenced(id, e.some)
              end(error) *> failAll(error)
            case Failure.Uncertain =>
              val error = FenceError.Uncertain(id, e)
              end(error) *> failAll(error)
            case Failure.Abortable =>
              kafkaProducer.abortTransaction.attempt.flatMap {
                case Right(()) =>
                  failAll(FenceError.Aborted(id, e))
                case Left(e1) =>
                  val error = FenceError.Uncertain(id, e1)
                  end(error) *> failAll(error)
              }
          }
      }
    }

    /**
     * Only the wait for the first write can be cancelled: a round that holds writes runs to its end,
     * so a release waits for the transaction in flight (at most the transaction timeout) and never
     * leaves a caller without an answer.
     */
    private[journal] def worker(window: FiniteDuration): F[Unit] = {
      val round = Async[F].uncancelable { poll =>
        for {
          first <- poll(queue.take)
          _ <- if (window > Duration.Zero) Temporal[F].sleep(window) else ().pure[F]
          rest <- queue.tryTakeN(none)
          batch = first :: rest
          error <- gone
          _ <- error.fold(transaction(batch)) { e => batch.traverse_ { _.result.complete(e.asLeft) } }
        } yield ()
      }
      round.foreverM
    }
  }

  private[journal] object FenceImpl {

    def of[F[_]: Async: FromTry](id: FenceId, kafkaProducer: Producer[F]): F[FenceImpl[F]] = {
      for {
        status <- Ref[F].of[Status](Status.Live)
        queue <- Queue.unbounded[F, Pending[F]]
      } yield new FenceImpl[F](id, kafkaProducer, status, queue)
    }

    /**
     * Creates the producer, fences every earlier producer of the id, and runs the worker. On
     * release the fence fails every write still queued, and the producer is closed: a transaction
     * still open then ends at the next fence of the id, or at its timeout.
     */
    def make[F[_]: Async: FromTry](
      id: FenceId,
      producerConfig: ProducerConfig,
      config: FencesConfig,
      producerOf: ProducerOf[F],
      log: Log[F],
    ): Resource[F, FenceImpl[F]] = {
      for {
        kafkaProducer <- producerOf(producerConfig)
        _ <- kafkaProducer.initTransactions.toResource
        fence <- Resource.make(of(id, kafkaProducer)) { fence =>
          fence.end(FenceError.Fenced(id, new IllegalStateException(s"fence $id released").some))
        }
        _ <- fence
          .worker(config.commitWindow)
          .onError { case e => log.error(s"fence $id: worker failed: $e", e) *> fence.end(FenceError.Fenced(id, e.some)) }
          .background
      } yield fence
    }
  }

}
