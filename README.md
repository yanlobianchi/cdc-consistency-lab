# cdc-consistency-lab

A small, runnable lab about one hard problem in database migrations with Change Data Capture:
**keeping the target consistent when events arrive out of order, twice, or not at all.**

Scenario: several legacy single-tenant PostgreSQL databases (one per customer) are being
migrated, live, into one multi-tenant database with a different model. Debezium streams every
change to Kafka and a Kafka Streams application translates the legacy model into the new one.

```
legacy_a ─┐                                          ┌─> target (multi-tenant)
          ├─ Debezium ─> Kafka ─> Kafka Streams app ─┤      batch, claim, claim_item,
legacy_b ─┘   ^                    (anti-corruption)  │      pending_claim
              │                                       │
              └──── debezium_signal <── reconciler ───┘
```

Everything here is generic and synthetic (insurers, batches and claims). It is a study
project, not code from any employer.

## The problems and the patterns used

| Problem | Pattern in this lab |
| --- | --- |
| Kafka orders events per partition, never across tables, so a `claim` can arrive before its `batch` | **Waiting area with a correlation key** (Aggregator): the claim is parked in `pending_claim` and released when the batch with the same `tenant + insurer + number` arrives |
| A claim and its batch processed at the same moment by two threads could both miss each other | Both sides take the same `pg_advisory_xact_lock` on the correlation key, inside the same transaction as the write |
| Replays, at-least-once delivery and snapshots send the same row many times | **Idempotent upserts** on the composite key `(tenant_id, legacy_id)` |
| Two tenants use the same legacy ids | `tenant_id` comes from the Debezium topic prefix and is part of every key |
| High-volume children (`claim_item`) would add lag if they had to wait for their parent | **Relaxed foreign key** for that table only; orphans are allowed for a short while |
| Events lost for good (bad offset, failed write, manual fix in the legacy DB) | **Reconciler**: anti-join finds orphans and stale waiting rows, then inserts a row in the legacy `debezium_signal` table; Debezium runs an **incremental snapshot** of just those rows and they flow through the normal path again |
| Legacy model leaking into the new one | The Streams app is an **anti-corruption layer**: it is the only place that knows both models |

Late data and lost data are handled the same way on purpose: since every write is idempotent,
asking for an unnecessary snapshot only costs a few duplicate events.

## Run the demo

Requirements: Docker with Compose. The app image is built with Gradle inside Docker.

```bash
./scripts/demo.sh          # starts everything and walks through the scenarios
docker compose down -v     # clean up
```

The script inserts a claim before its batch, shows it waiting and then released, adds a second
tenant with the same ids, deletes a claim from the target to simulate a lost event, and runs
`reconcile`, which makes Debezium send that claim again.

## Run the tests

Requirements: Java 21 and Docker (Testcontainers starts PostgreSQL). Gradle comes with the wrapper.

```bash
./gradlew build        # Windows: gradlew.bat build
```

The runnable jar ends up in `app/build/libs/app-all.jar`.

`ConsistencyTest` uses Kafka Streams' `TopologyTestDriver` with Debezium-shaped events against a
real PostgreSQL and covers: claim before batch, replays, tenant isolation, delete of a waiting
claim, 50 concurrent batch/claim races, and the reconciler signals.

## Layout

| Path | What |
| --- | --- |
| `legacy/` | Legacy schema (no FK between claim and batch, natural keys) and the signaling table |
| `target/init.sql` | Target schema: composite keys, real FK claim → batch, relaxed FK for items, `pending_claim` |
| `connectors/register.sh` | One Debezium connector per tenant (`topic.prefix` = tenant, `decimal.handling.mode=string`, signaling enabled) |
| `app/src/main/java/lab/Topology.java` | Kafka Streams topology subscribing to every tenant topic by pattern |
| `app/src/main/java/lab/TargetRepository.java` | Upserts, waiting area and correlation lock |
| `app/src/main/java/lab/Reconciler.java` | Anti-join checks and Debezium signals |

## Configuration (environment variables)

| Variable | Default |
| --- | --- |
| `KAFKA_BOOTSTRAP` | `localhost:9092` |
| `TARGET_JDBC_URL` | `jdbc:postgresql://localhost:5433/target` |
| `LEGACY_JDBC_URLS` | `tenant_a=jdbc:postgresql://localhost:5432/legacy_a,tenant_b=...legacy_b` |
| `DB_USER` / `DB_PASSWORD` | `postgres` / `postgres` |
| `PENDING_TIMEOUT_SECONDS` | `60` (how long a claim may wait before the reconciler asks for its batch) |
| `STREAM_THREADS` | `2` |

`java -jar app-all.jar` runs the stream; `java -jar app-all.jar reconcile` runs one reconciliation pass
(in production this would be a scheduled job).

## What a production version would add

Dead-letter topic for events that fail validation, metrics on waiting-area size and age,
batching of upserts, partitioning the work by tenant, and alerting when the reconciler keeps
finding the same gaps.

## License

MIT
