# Catch-up to upstream v11.4.1

Date: 2026-12-09. Jira: CORE-902 (lanes CORE-903 to CORE-907, defect CORE-908).

Base before: upstream `8f82e259` (2026-07-18, just after v9.1.1; see `V9_CATCHUP.md`). Base after: upstream master `52af8188` (2026-12-07, past v11.4.1), for the pull requests listed below. Upstream had moved 128 commits. About 20 change behaviour; the rest are Scala Steward bumps, CI changes and the sbt 2 migration.

## Port mechanics

Our master has upstream's history up to `8f82e259`, so each upstream pull request is a `git cherry-pick -x` of its squash commit, in upstream's order, one commit per pull request. Conflicts were of four kinds:

- upstream's `akka/` and `pekko/integration-tests/` files, which we do not have: deleted, and the Pekko side applied to `persistence/` or `tests/` by hand;
- MiMa filters in `build.sbt`: ours kept, since we publish under CalVer with no MiMa baseline;
- upstream's SAM desugaring (#1036, not taken), which re-indents the code later pull requests touch: we took upstream's file and re-applied our fork's delta;
- our CORE-229/249/371 work: see the adaptations below.

## Ported

| Upstream | What | Notes |
|---|---|---|
| [#932](https://github.com/evolution-gaming/kafka-journal/pull/932) | ConsumeTopic scaladoc: a record is never skipped | |
| [#938](https://github.com/evolution-gaming/kafka-journal/pull/938) | `JournalReadWorstCaseSpec`, JMH `JournalReadBenchmark` | the purge case expects the pointer to keep the purged head (CORE-249), from the #1066 commit on |
| [#944](https://github.com/evolution-gaming/kafka-journal/pull/944) | schema version in the replicator's metrics | |
| [#957](https://github.com/evolution-gaming/kafka-journal/pull/957) | one failing key no longer cancels the whole batch | upstream dropped its `attempt` with cats-effect 3.7.1 (#981); the catch-up first followed, but the cancellation comes from the parallel fold's `map2`, which typelevel/cats-effect#4451 does not touch. `ParSettled` keeps the keys apart, with a test that the plain fold cancels |
| [#1045](https://github.com/evolution-gaming/kafka-journal/pull/1045) | `exclude-topics` replicator setting | |
| [#1046](https://github.com/evolution-gaming/kafka-journal/pull/1046) | replication latency as a summary or a histogram | upstream parses `metrics.replication-latency-kind` but nothing reads it; here `Replicator.Metrics.make(registry, clientId, config)` applies it |
| [#1053](https://github.com/evolution-gaming/kafka-journal/pull/1053) | tunable head cache (`head-cache { timeout, expiry, remove-interval, partition { max-size, drop-upon-limit } }`) | `HeadCacheOf.apply` takes a `HeadCacheConfig`: the specs in `tests/` pass `config.journal.headCache.config` |
| [#1066](https://github.com/evolution-gaming/kafka-journal/pull/1066) | no head is synthesized for a delete; `HeadInfo` treats a delete after a purge as a no-op | adapted, see below; the client keeps reading the head before a delete |
| [#1076](https://github.com/evolution-gaming/kafka-journal/pull/1076) | `KafkaJournal`'s IO runtime overridable in subclasses | Pekko side only; the hook runs in the constructor, so a `null` from an override that returns a subclass `val` now fails with a message that says so |
| [#1075](https://github.com/evolution-gaming/kafka-journal/pull/1075) | `<prefix>_flows{kind=partitions\|keys}` gauge, in place of the broken `cache_size` | merged with our `gap` and `tieringDeleteRefused` metrics |
| [#1054](https://github.com/evolution-gaming/kafka-journal/pull/1054) | **the head cache answered `Empty` for journals dropped on a partition overflow, and recovery skipped records still only in Kafka** | the main correctness fix of this catch-up |
| [#1081](https://github.com/evolution-gaming/kafka-journal/pull/1081) | no replicated-offset reads for idle partitions | the `ShardedTopicCache` part is left out (#1068 deferred) |
| [#1082](https://github.com/evolution-gaming/kafka-journal/pull/1082) | records already replicated do not count towards the partition limit | |
| [#1084](https://github.com/evolution-gaming/kafka-journal/pull/1084) | `head-cache.poll-timeout` | the `ShardedHeadCache` part is left out |

## Adaptations to the purge tombstone (CORE-249), in the #1066 commit

Upstream reuses an id from seqNr 1 after a purge. Our replicator keeps the purged head as a tombstone, and the next incarnation continues above it.

- **`HeadInfo`.** Upstream's rules are kept: a delete after a purge is a no-op (`Purge + Delete = Purge`), and `Append + Delete` clamps at the append's seqNr. Our `purged` flag on an `Append` after a purge stays as well.
- **Replicator.** A delete on a tombstone is clamped to its seqNr by the existing path, so it cannot reach the next incarnation. Upstream's test "stale `delete` after `purge` does not hide subsequent appends" is rewritten for our model: a delete to 100 lands after the purge, the next incarnation starts at 3, and the head keeps `deleteTo = purgedTo = 2`.
- **The client clamp on `delete` stays.** Upstream dropped the head read before a delete and left the clamping to consumers. In our fork a delete past the head would then name events that never existed, and the short-replay refusal would refuse a replay for them: `JournalIntSpec` showed it with a first event at seqNr 2 on an empty journal. That case is out of Pekko's reach, but the owner chose to keep the refusal exact (9 Dec 2026). The cost is one head read per delete (the head cache, or the Kafka tail on a miss), plus the marker record it writes.
- **`Journals` (defect CORE-908, which predates this catch-up).** A cached head that says `purged` made the reader skip the replicated journal. The Kafka stream skips everything at or below the replicated offset, and the head cache learns that offset only by polling. So once the replicator had passed the next incarnation's first append, that incarnation was read from neither place. Now the reader reads the replicated offset once for a purged head. If that offset has reached the head's first append, the reader reads the replicated journal, and the same offset bounds the stream. `JournalSpec` covers it: "append, purge, append the next incarnation" and "… delete past the purged head …". On `master` the first of these fails in 10 head-cache configurations.

## External dependency bumps

| Dependency | was | now |
|---|---|---|
| kafka-clients | 4.3.1 | **4.4.0** |
| Pekko | 1.6.0 | **1.7.1** |
| cats-effect | 3.7.0 | **3.7.1** |
| lz4-java | 1.10.2 (transitive) | **at.yawk.lz4 1.15.0, pinned** ([lz4-java#186](https://github.com/yawkat/lz4-java/issues/186), fixed in 1.14.1) |
| jackson | 2.13.4 / 2.14.3 (transitive) | **2.23.0, pinned** |
| logback / slf4j | 1.5.38 / 2.0.18 | 1.6.8 / 2.0.20 |
| pureconfig | 0.17.10 | 0.17.12 |
| circe | 0.14.16 | 0.14.17 |

The pins sit in `libs`, so they reach consumers' POMs, not only our own classpath.

## Not taken, and why

- **sbt 2 migration**, and every CI or workflow commit: we stay on sbt 1.13.1 with our own CI.
- **#1036** SAM desugaring: 49 files, cosmetic.
- **#992 / #994** integration-test rework (our `tests/` has its own external-services mode), and **#991** demo module (we have the `AppendReplicateApp` drills).
- **#936** and **#960**: reverted upstream.
- **#939**: our build already lacks those dependencies.
- **Deferred:** #963, #1039, #1051, #1052 journal fork detection (CORE-905, after the fencing branch); #1068 sharded head cache, and the vendored library refresh in `libs/` (CORE-907).

## Wire-format check

The `ActionHeaderJsonSpec` golden files are unchanged: no ported pull request changes the Kafka record format.
