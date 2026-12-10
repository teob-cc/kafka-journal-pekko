package com.evolution.kafka.journal.replicator

import cats.syntax.all.*
import cats.{MonadThrow, Monoid, Parallel}
import com.evolutiongaming.catshelper.ParallelHelper.*

/**
 * Runs `f` for every entry in parallel, and fails only after every entry has settled.
 *
 * The parallel fold of [[com.evolutiongaming.catshelper.ParallelHelper]] combines the entries with
 * `map2` of the parallel applicative, which cancels the others when one fails. In the replicator a
 * failing key would then cancel the replication of the other keys of its batch, and their retries
 * would storm the semaphore (upstream #957). Here each entry's failure is caught, the results are
 * combined, and a failure is raised once all have finished.
 *
 * Upstream removed its `attempt` with cats-effect 3.7.1 (#981), on the strength of
 * typelevel/cats-effect#4451. That pull request rewrote `parTraverseN`, which this fold does not
 * use, so the cancellation stays and so does this.
 */
private[replicator] object ParSettled {

  def parFoldMap1[F[_], K, V, B](
    values: Map[K, V],
  )(
    f: (K, V) => F[B],
  )(implicit
    F: MonadThrow[F],
    P: Parallel[F],
    B: Monoid[B],
  ): F[B] = {
    values
      .parFoldMap1 { (key: K, value: V) => f(key, value).attempt }
      .flatMap { _.liftTo[F] }
  }
}
