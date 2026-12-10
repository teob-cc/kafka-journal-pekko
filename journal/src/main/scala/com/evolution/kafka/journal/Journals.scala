package com.evolution.kafka.journal

import cats.*
import cats.data.{NonEmptyList as Nel, NonEmptySet as Nes}
import cats.effect.*
import cats.effect.syntax.all.*
import cats.syntax.all.*
import com.evolution.kafka.journal.Journal.ConsumerPoolConfig
import com.evolution.kafka.journal.conversions.{ConversionMetrics, KafkaRead, KafkaWrite}
import com.evolution.kafka.journal.eventual.{EventualJournal, EventualRead}
import com.evolution.kafka.journal.util.Fail
import com.evolution.kafka.journal.util.Fail.implicits.*
import com.evolution.kafka.journal.util.SkafkaHelper.*
import com.evolution.kafka.journal.util.StreamHelper.*
import com.evolutiongaming.catshelper.*
import com.evolutiongaming.skafka
import com.evolutiongaming.skafka.consumer.ConsumerConfig
import com.evolutiongaming.skafka.producer.{Acks, ProducerConfig, ProducerRecord}
import com.evolutiongaming.skafka.{Bytes as _, *}
import com.evolutiongaming.sstream.Stream
import scodec.bits.ByteVector

import scala.concurrent.duration.*
import scala.util.Try

trait Journals[F[_]] {

  /**
   * The journal of `key`. A journal set up with fences asks its `FenceOf` for the writer of each
   * append, delete and purge when the write starts.
   */
  def apply(key: Key): Journal[F]

  /**
   * The journal of `key` whose appends, deletes and purges go through `writer`, named by the caller
   * when it accepted the write (CORE-877): see [[FenceOf]]. An implementation that cannot route
   * writes through a writer fails closed: [[Journals.bound]] gives it the journal of `key` for an
   * unfenced writer, and refuses the writes of any other.
   */
  def apply(key: Key, writer: FenceOf.Writer[F]): Journal[F]
}

object Journals {

  def empty[F[_]: MonadThrowable]: Journals[F] = const(Journal.empty[F])

  def const[F[_]: MonadThrowable](journal: Journal[F]): Journals[F] = {
    class Const
    new Const with Journals[F] {
      def apply(key: Key): Journal[F] = journal
      def apply(key: Key, writer: FenceOf.Writer[F]): Journal[F] = bound(key, journal, writer)
    }
  }

  /**
   * `journal`, the journal of `key` of an implementation that cannot route writes through a writer,
   * bound to `writer`: an unfenced writer writes through it, any other has its appends, deletes and
   * purges refused with [[FenceError.Refused]], nothing sent. Reads go to `journal`.
   */
  def bound[F[_]: MonadThrowable](key: Key, journal: Journal[F], writer: FenceOf.Writer[F]): Journal[F] = {
    writer match {
      case FenceOf.Writer.Unfenced() =>
        journal
      case writer =>
        val reason = writer match {
          case FenceOf.Writer.Refused(reason) => reason
          case _ => "the journal cannot write through a fence"
        }
        def refused[A]: F[A] = FenceError.Refused(key, reason).raiseError[F, A]
        class Bound
        new Bound with Journal[F] {
          def append[A](
            events: Nel[Event[A]],
            metadata: RecordMetadata,
            headers: Headers,
          )(implicit
            kafkaWrite: KafkaWrite[F, A],
          ): F[PartitionOffset] = refused

          def read[A](
            from: SeqNr,
          )(implicit
            kafkaRead: KafkaRead[F, A],
            eventualRead: EventualRead[F, A],
          ): Stream[F, EventRecord[A]] = journal.read[A](from)

          def pointer: F[Option[SeqNr]] = journal.pointer

          def delete(to: DeleteTo): F[Option[PartitionOffset]] = refused

          def purge: F[Option[PartitionOffset]] = refused

          def mark(id: String): F[PartitionOffset] = journal.mark(id)
        }
    }
  }

  def make[
    F[
      _,
    ]: Async: FromTry: Fail: LogOf: KafkaConsumerOf: KafkaProducerOf: HeadCacheOf: RandomIdOf: MeasureDuration: JsonCodec,
  ](
    config: JournalConfig,
    origin: Option[Origin],
    eventualJournal: EventualJournal[F],
    journalMetrics: Option[JournalMetrics[F]],
    conversionMetrics: Option[ConversionMetrics[F]],
    consumerPoolConfig: ConsumerPoolConfig,
    consumerPoolMetrics: Option[ConsumerPoolMetrics[F]],
    callTimeThresholds: Journal.CallTimeThresholds,
    fenceOf: FenceOf[F],
  ): Resource[F, Journals[F]] = {

    val consumer = Consumer.make[F](config.kafka.consumer, config.pollTimeout)

    val headCache = {
      if (config.headCache.enabled) {
        HeadCacheOf[F].apply(config.kafka.consumer, eventualJournal, config.headCache.config)
      } else {
        Resource.pure[F, HeadCache[F]](HeadCache.empty[F])
      }
    }

    for {
      producer <- Producer.make[F](config.kafka.producer)
      log <- LogOf[F].apply(Journals.getClass).toResource
      headCache <- headCache
      consumer <- ConsumerPool.make[F](consumerPoolConfig, consumerPoolMetrics, consumer)
    } yield {
      val withLog = apply(
        origin,
        producer,
        consumer,
        eventualJournal,
        headCache,
        log,
        conversionMetrics,
        config.refuseShortReplay,
        fenceOf,
      )
        .withLog(log, callTimeThresholds)
      journalMetrics.fold(withLog) { metrics => withLog.withMetrics(metrics) }
    }
  }

  def apply[F[_]: Clock: RandomIdOf: Fail: JsonCodec: MeasureDuration](
    origin: Option[Origin],
    producer: Producer[F],
    consumer: Resource[F, Consumer[F]],
    eventualJournal: EventualJournal[F],
    headCache: HeadCache[F],
    log: Log[F],
    conversionMetrics: Option[ConversionMetrics[F]],
  )(implicit
    F: MonadCancel[F, Throwable],
  ): Journals[F] = {
    apply[F](
      origin = origin,
      producer = producer,
      consumer = consumer,
      eventualJournal = eventualJournal,
      headCache = headCache,
      log = log,
      conversionMetrics = conversionMetrics,
      refuseShortReplay = true,
      fenceOf = FenceOf.unfenced[F],
    )
  }

  /**
   * @param fenceOf
   *   who writes each key's appends, deletes and purges: the shared producer, a fence or nobody
   *   (CORE-875)
   */
  def apply[F[_]: Clock: RandomIdOf: Fail: JsonCodec: MeasureDuration](
    origin: Option[Origin],
    producer: Producer[F],
    consumer: Resource[F, Consumer[F]],
    eventualJournal: EventualJournal[F],
    headCache: HeadCache[F],
    log: Log[F],
    conversionMetrics: Option[ConversionMetrics[F]],
    refuseShortReplay: Boolean,
    fenceOf: FenceOf[F],
  )(implicit
    F: MonadCancel[F, Throwable],
  ): Journals[F] = {
    implicit val fromAttempt: FromAttempt[F] = FromAttempt.lift[F]
    implicit val fromJsResult: FromJsResult[F] = FromJsResult.lift[F]

    of[F](
      eventual = eventualJournal,
      consumeActionRecords = ConsumeActionRecords[F](consumer),
      produce = Produce[F](producer, origin),
      headCache = headCache,
      log = log,
      conversionMetrics = conversionMetrics,
      refuseShortReplay = refuseShortReplay,
      fencing = Produce.fencing[F](producer, origin, fenceOf).some,
    )
  }

  def apply[F[_]: RandomIdOf: MeasureDuration](
    eventual: EventualJournal[F],
    consumeActionRecords: ConsumeActionRecords[F],
    produce: Produce[F],
    headCache: HeadCache[F],
    log: Log[F],
    conversionMetrics: Option[ConversionMetrics[F]],
  )(implicit
    F: MonadCancel[F, Throwable],
  ): Journals[F] = {
    of[F](
      eventual = eventual,
      consumeActionRecords = consumeActionRecords,
      produce = produce,
      headCache = headCache,
      log = log,
      conversionMetrics = conversionMetrics,
      refuseShortReplay = true,
    )
  }

  /**
   * @param refuseShortReplay
   *   a replay that would start at or below `deleteTo`, with no epoch record retained above it,
   *   fails with [[ShortReplayError]]. With `false` it starts at `deleteTo + 1`, as Pekko's journal
   *   contract expects from a journal whose callers keep their state in a snapshot store
   * @param produce
   *   produces the markers, and every write when there is no `fencing`
   * @param fencing
   *   names the writer of each append, delete and purge, and produces it through that writer
   */
  def of[F[_]: RandomIdOf: MeasureDuration](
    eventual: EventualJournal[F],
    consumeActionRecords: ConsumeActionRecords[F],
    produce: Produce[F],
    headCache: HeadCache[F],
    log: Log[F],
    conversionMetrics: Option[ConversionMetrics[F]],
    refuseShortReplay: Boolean,
    fencing: Option[Produce.Fencing[F]] = None,
  )(implicit
    F: MonadCancel[F, Throwable],
  ): Journals[F] = {

    val appendMarker = AppendMarker(produce)

    def writesOf(key: Key, writer: FenceOf.Writer[F]): Produce[F] = {
      fencing.fold {
        writer match {
          case FenceOf.Writer.Unfenced() =>
            produce
          case _ =>
            Produce.const(FenceError.Refused(
              key,
              "the journal is not set up for fences",
            ).raiseError[F, PartitionOffset])
        }
      } { _.produce(writer) }
    }

    def kafkaWriteWithMetrics[A](
      implicit
      kafkaWrite: KafkaWrite[F, A],
    ) =
      conversionMetrics.fold(kafkaWrite) { metrics =>
        kafkaWrite.withMetrics(metrics.kafkaWrite)
      }

    def kafkaReadWithMetrics[A](
      implicit
      kafkaRead: KafkaRead[F, A],
    ) =
      conversionMetrics.fold(kafkaRead) { metrics =>
        kafkaRead.withMetrics(metrics.kafkaRead)
      }

    def headAndStream(key: Key, from: SeqNr): F[(HeadInfo, F[StreamActionRecords[F]])] = {
      for {
        marker <- appendMarker(key)
        result <- {
          marker
            .offset
            .dec[Try]
            .toOption
            .fold {
              (HeadInfo.empty, StreamActionRecords.empty[F].pure[F]).pure[F]
            } { offset =>
              def streamOf(offsetReplicated: Option[Offset]) =
                StreamActionRecords(key, from, marker, offsetReplicated, consumeActionRecords)
              def stream = eventual
                .offset(key.topic, marker.partition)
                .map(streamOf)
              headCache
                .get(key, marker.partition, offset)
                .flatMap {
                  /*
                   * The head cache learns the replicated offset by polling, so it may still hold
                   * records the stream skips as replicated. A purged head whose first append is
                   * already replicated would then read neither the replicated journal nor Kafka.
                   * Replication keeps offset order: that append's purge is replicated too, and the
                   * replicated journal holds only the next incarnation. One replicated offset is
                   * read for both the decision and the stream, so they cannot disagree.
                   */
                  case Some(a: HeadInfo.Append) if a.purged =>
                    eventual
                      .offset(key.topic, marker.partition)
                      .map { offsetReplicated =>
                        val head = if (offsetReplicated.exists { _ >= a.offset }) a.copy(purged = false) else a
                        (head, streamOf(offsetReplicated).pure[F])
                      }
                  case Some(headInfo) =>
                    (headInfo, stream).pure[F]
                  case None =>
                    for {
                      stream <- stream
                      headInfo <- stream(none).fold(HeadInfo.empty) { (info, action) =>
                        info(action.action.header, action.offset)
                      }
                    } yield {
                      (headInfo, stream.pure[F])
                    }
                }
            }
        }
      } yield result
    }

    class Main

    new Main with Journals[F] {

      def apply(key: Key): Journal[F] = {
        val writes = fencing.fold(produce.pure[F]) { fencing =>
          fencing.fenceOf(key).map { fencing.produce }
        }
        journalOf(key, writes)
      }

      def apply(key: Key, writer: FenceOf.Writer[F]): Journal[F] = {
        journalOf(key, writesOf(key, writer).pure[F])
      }

      /**
       * @param writes
       *   the producer of an append, delete or purge, run once when the write starts
       */
      def journalOf(key: Key, writes: F[Produce[F]]): Journal[F] = {
        new Main with Journal[F] {

          def append[A](
            events: Nel[Event[A]],
            metadata: RecordMetadata,
            headers: Headers,
          )(implicit
            kafkaWrite: KafkaWrite[F, A],
          ): F[PartitionOffset] = {
            for {
              writes <- writes
              _ <- EpochMark.of(key, events.toList, headers).liftTo[F]
              result <- AppendEvents(writes).apply(key, events, metadata, headers)(using kafkaWriteWithMetrics)
            } yield result
          }

          def read[A](
            from: SeqNr,
          )(implicit
            kafkaRead: KafkaRead[F, A],
            eventualRead: EventualRead[F, A],
          ): Stream[F, EventRecord[A]] = {

            def readEventual(from: SeqNr) = {
              eventual
                .read(key, from)
                .mapM { _.traverse(eventualRead.apply) }
            }

            def read(head: HeadInfo, stream: F[StreamActionRecords[F]], from: SeqNr) = {

              def empty = Stream.empty[F, EventRecord[A]]

              head match {
                case HeadInfo.Empty =>
                  readEventual(from)

                case a: HeadInfo.Append =>
                  def read(seqNr: SeqNr) = {
                    for {
                      stream <- stream.toStream
                      readKafka = (seqNr: SeqNr, offset0: Option[Offset]) => {
                        // TODO refactor this, pass from offset, rather than from - 1
                        val offset = a
                          .offset
                          .dec[Try]
                          .toOption
                          .max { offset0 }
                        val records = for {
                          record <- stream(offset)
                          action <- record.action match {
                            case a: Action.Append => Stream[F].single(a)
                            case _: Action.Delete => Stream[F].empty
                            case _: Action.Purge => Stream[F].empty
                          }
                          if action.range.to >= seqNr
                          events <- kafkaReadWithMetrics
                            .apply(action.toPayloadAndType)
                            .toStream
                          event <- events
                            .events
                            .toStream1[F]
                          if event.seqNr >= seqNr
                        } yield {
                          EventRecord(action, event, record.partitionOffset, events.metadata)
                        }
                        records.stateful(seqNr) {
                          case (seqNr, a) =>
                            if (seqNr <= a.seqNr) {
                              val seqNr1 = a
                                .seqNr
                                .next[Option]
                              (seqNr1, Stream[F].single(a))
                            } else {
                              (seqNr.some, Stream[F].empty[EventRecord[A]])
                            }
                        }
                      }
                      // a purge precedes the appends: the replicated journal is of a purged incarnation
                      eventual = if (a.purged) Stream.empty[F, EventRecord[A]] else readEventual(seqNr)
                      event <- eventual.flatMapLast {
                        case Some(event) =>
                          event
                            .seqNr
                            .next[Option]
                            .fold {
                              Stream[F].empty[EventRecord[A]]
                            } { seqNr =>
                              readKafka(seqNr, event.offset.some)
                            }
                        case None =>
                          readKafka(seqNr, none)
                      }
                    } yield event
                  }

                  a
                    .deleteTo
                    .fold {
                      read(from)
                    } { deleteTo =>
                      deleteTo
                        .value
                        .next[Option]
                        .fold(empty) { min => read(min max from) }
                    }

                case a: HeadInfo.Delete =>
                  a
                    .deleteTo
                    .value
                    .next[Option]
                    .fold(empty) { min => readEventual(min max from) }

                case HeadInfo.Purge =>
                  empty
              }
            }

            /*
             * A replay starts at the latest cutoff of the replicated head, an epoch record, when it
             * is above both `from` and `deleteTo`. A cutoff still in the Kafka tail is not known
             * here: the replay then starts at the previous one and passes through it.
             *
             * A replay that would still start at or below `deleteTo` is refused: the events it asks
             * for are gone. The events of a purged incarnation are not asked for: a purge is not
             * a short replay.
             */
            def replayFrom(head: HeadInfo): F[SeqNr] = {
              head match {
                case HeadInfo.Purge => from.pure[F]
                case a: HeadInfo.Append if a.purged => from.pure[F]
                case head =>
                  val deleteToTail = head match {
                    case a: HeadInfo.Append => a.deleteTo
                    case a: HeadInfo.Delete => a.deleteTo.some
                    case _ => none[DeleteTo]
                  }
                  eventual
                    .pointer(key)
                    .flatMap { pointer =>
                      val deleteTo = deleteToTail max pointer.flatMap { _.deleteTo }
                      val from1 = pointer
                        .flatMap { _.cutoff }
                        .filter { cutoff => cutoff > from && deleteTo.forall { _.value < cutoff } }
                        .getOrElse(from)
                      val purgedTo = pointer.flatMap { _.purgedTo }
                      deleteTo match {
                        case Some(deleteTo)
                            if refuseShortReplay &&
                              from1 <= deleteTo.value &&
                              purgedTo.forall { _ < deleteTo.value } =>
                          ShortReplayError(key, from, deleteTo).raiseError[F, SeqNr]
                        case _ =>
                          from1.pure[F]
                      }
                    }
              }
            }

            for {
              headAndStream <- headAndStream(key, from).toStream
              (head, stream) = headAndStream
              from <- replayFrom(head).toStream
              _ <- log.debug(s"$key read info: $head, from: $from").toStream
              eventRecord <- read(head, stream, from)
            } yield eventRecord
          }

          def pointer: F[Option[SeqNr]] = {

            // TODO refactor, we don't need to call `eventual.pointer` without using it's offset
            def pointerEventual = {
              eventual
                .pointer(key)
                .map { pointer =>
                  pointer.map { _.seqNr }
                }
            }
            /*
             * A purge still in the Kafka tail: the head it will keep as a tombstone is the latest
             * seqNr appended before it, replicated or not. The id is never reborn at seq 1.
             */
            def pointerPurged(stream: F[StreamActionRecords[F]]) = {
              for {
                stream <- stream
                tail <- stream(none).fold(none[SeqNr]) { (seqNr, record) =>
                  record.action.header match {
                    case a: ActionHeader.Append => seqNr max a.range.to.some
                    case _ => seqNr
                  }
                }
                pointer <- pointerEventual
              } yield tail max pointer
            }

            for {
              headAndStream <- headAndStream(key, SeqNr.min)
              (headInfo, stream) = headAndStream
              pointer <- headInfo match {
                case HeadInfo.Empty => pointerEventual
                case a: HeadInfo.Append => a.seqNr.some.pure[F]
                case _: HeadInfo.Delete => pointerEventual
                case HeadInfo.Purge => pointerPurged(stream)
              }
            } yield pointer
          }

          def delete(to: DeleteTo): F[Option[PartitionOffset]] = {
            /*
             * Fork: the delete is clamped to the head before it is produced, and a journal with no
             * head gets none. Upstream #1066 dropped this read and leaves the clamping to the
             * consumers, but a delete past the head would then name events that never existed, and
             * the short-replay refusal (`replayFrom`) would refuse a replay for them.
             */
            for {
              writes <- writes
              seqNr <- pointer
              result <- seqNr.traverse { seqNr =>
                writes.delete(key, seqNr.toDeleteTo min to)
              }
            } yield result
          }

          def purge: F[Option[PartitionOffset]] = {
            for {
              writes <- writes
              result <- writes.purge(key)
            } yield result.some
          }

          def mark(id: String): F[PartitionOffset] = {
            produce.mark(key, RandomId(id))
          }
        }
      }
    }
  }

  trait Producer[F[_]] {

    def send(record: ProducerRecord[String, ByteVector]): F[PartitionOffset]
  }

  object Producer {

    def make[F[_]: Monad: KafkaProducerOf: FromTry: Fail](config: ProducerConfig): Resource[F, Producer[F]] = {

      val acks = config.acks match {
        case Acks.None => Acks.One
        case acks => acks
      }

      val config1 = config.copy(
        acks = acks,
        idempotence = true,
        retries = config.retries max 10,
        common = config
          .common
          .copy(
            clientId = config.common.clientId.getOrElse("journal").some,
            sendBufferBytes = config.common.sendBufferBytes max 1000000,
          ),
      )

      for {
        kafkaProducer <- KafkaProducerOf[F].apply(config1)
      } yield {
        import com.evolution.kafka.journal.util.SkafkaHelper.*
        apply(kafkaProducer)
      }
    }

    def apply[F[_]: Monad: Fail](
      producer: KafkaProducer[F],
    )(implicit
      toBytesKey: skafka.ToBytes[F, String],
      toBytesValue: skafka.ToBytes[F, ByteVector],
    ): Producer[F] = {
      (record: ProducerRecord[String, ByteVector]) =>
        {
          for {
            metadata <- producer.send(record)(using toBytesKey, toBytesValue)
            partition = metadata.topicPartition.partition
            offset <- metadata
              .offset
              .fold {
                "metadata.offset is missing, make sure ProducerConfig.acks set to One or All".fail[F, Offset]
              } {
                _.pure[F]
              }
          } yield {
            PartitionOffset(partition, offset)
          }
        }
    }
  }

  trait Consumer[F[_]] {

    def assign(partitions: Nes[TopicPartition]): F[Unit]

    def seek(partition: TopicPartition, offset: Offset): F[Unit]

    def poll: F[ConsRecords]
  }

  object Consumer {

    def make[F[_]: MonadThrowable: KafkaConsumerOf: FromTry](
      config: ConsumerConfig,
      pollTimeout: FiniteDuration,
    ): Resource[F, Consumer[F]] = {
      import com.evolution.kafka.journal.util.SkafkaHelper.*

      // committed records only: a fenced writer's aborted transactions never reach a reader (CORE-875)
      val config1 = config.copy(groupId = None, autoCommit = false).readCommitted

      for {
        kafkaConsumer <- KafkaConsumerOf[F].apply[String, ByteVector](config1)
      } yield {
        apply[F](kafkaConsumer, pollTimeout)
      }
    }

    def apply[F[_]](
      consumer: KafkaConsumer[F, String, ByteVector],
      pollTimeout: FiniteDuration,
    ): Consumer[F] = {
      class Main
      new Main with Consumer[F] {

        def assign(partitions: Nes[TopicPartition]): F[Unit] = {
          consumer.assign(partitions)
        }

        def seek(partition: TopicPartition, offset: Offset): F[Unit] = {
          consumer.seek(partition, offset)
        }

        def poll: F[ConsRecords] = {
          consumer.poll(pollTimeout)
        }
      }
    }
  }

  implicit class JournalsOps[F[_]](val self: Journals[F]) extends AnyVal {

    /**
     * Wraps every journal of `self` with `f`, keeping the writer a caller names.
     */
    private def mapJournal(f: (Key, Journal[F]) => Journal[F]): Journals[F] = {
      val self1 = self
      new Journals[F] {
        def apply(key: Key): Journal[F] = f(key, self1(key))
        def apply(key: Key, writer: FenceOf.Writer[F]): Journal[F] = f(key, self1(key, writer))
      }
    }

    def withLog(
      log: Log[F],
      config: Journal.CallTimeThresholds = Journal.CallTimeThresholds.default,
    )(implicit
      F: FlatMap[F],
      measureDuration: MeasureDuration[F],
    ): Journals[F] = mapJournal { (key, journal) => journal.withLog(key, log, config) }

    def withLogError(
      log: Log[F],
    )(implicit
      F: MonadThrowable[F],
      measureDuration: MeasureDuration[F],
    ): Journals[F] = mapJournal { (key, journal) => journal.withLogError(key, log) }

    def withMetrics(
      metrics: JournalMetrics[F],
    )(implicit
      F: MonadThrowable[F],
      measureDuration: MeasureDuration[F],
    ): Journals[F] = mapJournal { (key, journal) => journal.withMetrics(key.topic, metrics) }

    def mapK[G[_]](fg: F ~> G, gf: G ~> F): Journals[G] = {
      val self1 = self
      new Journals[G] {
        def apply(key: Key): Journal[G] = self1(key).mapK(fg, gf)
        def apply(key: Key, writer: FenceOf.Writer[G]): Journal[G] =
          self1(key, writer.mapK(gf, fg)).mapK(fg, gf)
      }
    }
  }
}
