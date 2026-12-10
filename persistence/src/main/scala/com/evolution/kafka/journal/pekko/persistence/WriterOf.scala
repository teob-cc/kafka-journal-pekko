package com.evolution.kafka.journal.pekko.persistence

import cats.data.NonEmptyList as Nel
import com.evolution.kafka.journal.{FenceOf, Key}
import org.apache.pekko.persistence.PersistentRepr

/**
 * Names the writer of a write the plugin's adapter starts on (CORE-877): the shared producer, a
 * fence, or nobody. The adapter asks before it batches and serializes the write, and every append
 * of the write goes through that writer, however long the write then takes.
 *
 * A writer named from the fence current at that moment, as [[WriterOf.apply]] does, binds the
 * write only from then on. A write can wait before it: in the journal actor's mailbox, in the
 * plugin's futures, in `ToKey`. If the owner of a key changes meanwhile, the write goes through the
 * new owner's fence. A writer that must be bound from the moment it persists carries its ownership
 * in its events, for instance an epoch in their payload or the `writerUuid` of its incarnation, and
 * a `WriterOf` of its own names the writer from that: the fence of that ownership while it lasts,
 * [[FenceOf.Writer.Refused]] once it has ended.
 */
trait WriterOf[F[_]] {

  /** The writer of an append of `key`: `writes` are its events, in the order they were persisted. */
  def append(key: Key, writes: Nel[PersistentRepr]): F[FenceOf.Writer[F]]

  /**
   * The writer of a delete of `key`. A Pekko delete carries nothing of its writer, so this can only
   * name the writer current when the delete reaches the adapter.
   */
  def delete(key: Key): F[FenceOf.Writer[F]]
}

object WriterOf {

  private final class Current[F[_]](val fenceOf: FenceOf[F]) extends WriterOf[F] {
    def append(key: Key, writes: Nel[PersistentRepr]): F[FenceOf.Writer[F]] = fenceOf(key)
    def delete(key: Key): F[FenceOf.Writer[F]] = fenceOf(key)
  }

  /** The writer `fenceOf` names for the key when the adapter starts on the write. */
  def apply[F[_]](fenceOf: FenceOf[F]): WriterOf[F] = new Current(fenceOf)

  /** Whether `writerOf` is [[apply]] of [[FenceOf.unfenced]]: every write takes the shared producer. */
  def isUnfenced(writerOf: WriterOf[?]): Boolean = writerOf match {
    case writerOf: Current[?] => FenceOf.isUnfenced(writerOf.fenceOf)
    case _ => false
  }
}
