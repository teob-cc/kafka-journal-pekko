# CLAUDE.md

Agent takeover context for this repository. Read this first; it links everything else.

## What this repository is

The **teob-cc fork of [evolution-gaming/kafka-journal](https://github.com/evolution-gaming/kafka-journal)** — a Kafka-first event journal with Cassandra as the eventual long-term store, exposing an Apache Pekko persistence plugin. We insourced it, migrated it to **Scala 3**, and publish it under **`cc.teob`** coordinates to Maven Central (and, through the lambda-house mirror's `mirror` branch, to the lambda-house Nexus teob builds from). It is the intended scalable journal backend for the TEOB event-sourcing framework (`~/work/teob`).

Key facts:

- **Vendored dependencies:** all 17 Evolution libraries (skafka, scassandra, cats-helper, scache, cassandra-sync, smetrics, …) live as *source* in `libs/` (~21.8k lines). A quirk in any client library is a patchable event here, not an upstream ticket. See `NOTICE.md` for provenance.
- **Platform:** we run this against **Apache Kafka 4.3.2** (KRaft, single combined controller+broker node; Strimzi on the platform) and **ScyllaDB** (CQL) — *not* Cassandra, which exists in our world only as a client protocol. Until 2026-11 the broker was Redpanda v25.1.1 (gating spike 2026-07-19: full `IntegrationSuite` **149/149 green** against Redpanda + Scylla 2025.1, zero client patches); INFRA-205 replaced it with Apache Kafka at every level (dev, CI, cluster) because Redpanda's Community Edition is being restricted. Local stack: `docker compose up -d --wait` (see `docker-compose.yml`), then `KAFKA_JOURNAL_EXTERNAL_SERVICES=true sbt tests/test`. **Full suite runs (anything including the Pekko TCK) need fresh volumes — `docker compose down -v` first**: the TCK uses fixed persistence ids and assumes a virgin journal; stale data shows up as JSON-decode fallback failures in the replay specs, not as an honest "dirty state" error.
- **History discipline:** our commits are a short readable stack replayed on top of upstream master (insourcing → scala-3 migration → v9.1.1 catch-up → stabilize → identity → publish pipeline → clone spike). We **rebase onto upstream**, never merge. After a rebase, push is `git push --force-with-lease origin master`.

## Remotes — careful

| remote | URL | role |
|---|---|---|
| `origin` | teob-cc/kafka-journal-pekko | ours — push here, `--force-with-lease` after rebases |
| `upstream` | evolution-gaming/kafka-journal | **fetch-only** — push URL set to `DISABLED` |

Versioning is **CalVer** (`build.sbt`): base `<yyyyMM>.<minor>` bumped by hand (`versionBase`). Every build is `<base>-SNAPSHOT`; a release names its version (`<base>.<n>`, e.g. `202611.1.0`; the minor is not zero-padded, matching teob's tags) through `PACKAGE_VERSION`.

Publishing — **releases only, on purpose**:
- A master push (and every PR) runs `e2e.yml` (the full IntegrationSuite against Kafka + Scylla). Nothing is published from it: the snapshot publish was dropped in #1 (Central rejects SNAPSHOTs for cc.teob and nothing consumed them).
- `release.yml` is dispatched by hand with a `version`. It refuses a commit whose e2e did not pass and a version already tagged, then releases to Maven Central, publishes to the platform Nexus, hands the commit to the lambda-house mirror and tags `v<version>`. `dry_run` builds, signs and stages only.
- teob and every other service depend on releases only, never on snapshots.
- The repository is public; every workflow runs on `[self-hosted, teob-cc-public]`, teob-cc's runner pool for public repositories (runner group `public`, on the prod cluster since the test cluster went, INFRA-268: no cluster secrets, internet-only egress, fork PRs wait for approval). Never on GitHub-hosted runners.

## Documents in this repo

- `docs/SCALA3_MIGRATION.md` — how the Scala 3 migration was done, patterns used.
- `docs/V9_CATCHUP.md` — the v6.2.0→v9.1.1 catch-up: what was ported, vendored-library refresh table (skafka 20.2.1 = kafka-clients 4.x).
- `docs/V11_CATCHUP.md` — the v9.1.1→v11.4.1 catch-up (CORE-902): pull requests ported one commit each by cherry-pick, the adaptations to our purge tombstone, dependency pins (lz4-java, jackson), and what was not taken and why.
- `docs/DRIVER4_CATCHUP.md` — the driver-4 migration record (done 2026-07-19): everything now rides java-driver-core 4.19.0 via vendored `scassandra4`; the DataStax 3.11.5 driver and driver-3 scassandra are gone. Includes the re-sync SHA and follow-ups.
- `docs/Notes for Next Developer.md` — **upstream's** architecture notes (actions model, reading flow); starts with a warning that it may be outdated, but the actions/marker model description is still the best intro to how the journal actually works.

## The roadmap lives in teob

Two plans in `~/work/teob/.claude/plans/` drive all work here:

- **`kafka-journal-integration.md`** — TEOB↔kafka-journal integration study: Pekko plugin config, snapshot strategy (pekko-persistence-cassandra until upstream [#532](https://github.com/evolution-gaming/kafka-journal/issues/532) lands), the read-side port (`KafkaReadJournal`, `KafkaCategoryEventSource` — shared journal, per-service Postgres views), `PekkoKafkaJournalService` template. Effort L–XL.
- **`kafka-cassandra-provisioning.md`** — infra: clones everywhere (compose→CI→cit→prod), single-node-first topology, capacity arithmetic, GitOps file lists, CI lanes (§9: per-PR clone-e2e with the same pinned images; weekly upstream canary), staged rollout with the spike result recorded.
- Related: `kafka-journal-insourcing.md` — how the fork came to be.

## Near-term work queue (from the plans)

1. **`ResetPointersApp`** admin tool: after a topic recreation or a broker swap (e.g. INFRA-205's Redpanda → Kafka move), `pointer2`/`metajournal` in Scylla reference stale offsets; upstream documents nothing. Needed for the single-node recovery runbook.
2. **Watch upstream #532** (Cassandra snapshot store) — when it ships, evaluate replacing pekko-persistence-cassandra for TEOB snapshots.
3. **Catch-up cadence:** track upstream master; small, frequent catch-ups beat big ones. The v11.4.1 one (`docs/V11_CATCHUP.md`) took 128 upstream commits at once; its leftovers are CORE-905 (fork detection, after fencing) and CORE-907 (sharded head cache, vendored library refresh).

Done 2026-07-20: the CI lanes from provisioning plan §9 are live — `e2e.yml` (clone-e2e: PR + master push + dispatch, compose stack in external-services mode, Harbor Docker-Hub proxy images) and `upstream-canary.yml` (weekly Monday 03:00 UTC + dispatch, testcontainers path on upstream pins via `KJ_KAFKA_IMAGE`/`KJ_CASSANDRA_IMAGE`). Both validated green: 149/149, ~10–13 min per run.

## Working conventions

- Commit style: lowercase, terse subject, no conventional-commit prefixes (see `git log`).
- `sbt check` is the green bar upstream used; unit tests via `sbt test` need no containers; `tests/` (integration) needs the compose stack or testcontainers.
- Formatting: scalafmt (`sbt scalafmtAll`), config in `.scalafmt.conf`.
- Two operational gotchas, learned the hard way: `Replicator.make` starts replication fibers **on resource allocation** (the yielded `F[Unit]` is only a completion handle — anything allocating it has a live replicator); sbt-forked test JVMs have `java @argsfile` cmdlines, so kill them **by classpath** (`lsof -p <pid> | grep kafka-journal`), never by process-name match.
- Drill knobs on `AppendReplicateApp`: `KJ_MODE=both|append|replicate`, `KJ_ID_PREFIX=<p>` — used for replicator stop/catch-up drills.
