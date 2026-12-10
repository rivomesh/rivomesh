# RM-SDD-014 v0.1 · Synchronization performance and native type fidelity · Acceptance

| ID | Acceptance criteria | State | Evidence |
|---|---|---|---|
| AC-SP-01 | Generic JDBC snapshots write in chunks. Batch failures roll back, and restarting preserves snapshot checkpoints and receipt semantics. | DONE | JDBC batches up to 256 rows within the original chunk transaction and retains existing receipts. H2 tests cover rollback, restarting the same chunk, duplicate delivery and keyless row identity. |
| AC-SP-02 | Compatible sources and targets may use native type mappings. Existing validation and conversion apply to incompatible schemas, dialects and precision. | DONE | The PostgreSQL 17.12 and MySQL 8.4.13 same-product profiles passed live preflight, auto-creation, exact existing-table checks, snapshot, CDC and forced restart. Legacy tasks resumed with their original fingerprint, generation and receipts. Separate live fixtures cover cross-encoding and incompatible cases. |
| AC-SP-03 | CDC uses bounded memory acceleration and measures throughput, latency and capacity. Durability precedes source acknowledgement, and crash recovery preserves transaction order and receipts. | DONE | Bounded projection, throughput and tail latency, independent external journal backpressure, crash recovery and sustained dual-target delivery passed. Phase timing covers source commit, journal append, target queueing, apply and acknowledgment. |

## MySQL to PostgreSQL container comparison

On one Docker Desktop host, each run used 10,000 rows, 256 bytes per row, 1,000 rows per chunk, and a local journal. Source and target content digests matched in both phases. The baseline application JAR SHA-256 begins with `3fb92ac20934`. The final candidate retains batched snapshots after reverting the CDC wakeup experiment, with SHA-256 beginning with `222393134465`. [Reproduction script](../../../tests/benchmark.py)

| Phase | Baseline, 3 runs | Final candidate, 2 runs |
|---|---:|---:|
| Startup to snapshot visibility | 8.33–11.28 s | 5.95–7.03 s |
| Start of writes to CDC catch-up, 12,000 changes | 5.13–5.88 s | 6.10–7.22 s |

The sample verifies batch writes and shows slower CDC catch-up. CDC content validation passed and performance acceptance remains open.

### Subscription reads during steady delivery

The same host, dataset, resource limits and local journal were used for four runs in baseline, candidate, candidate, baseline order. The baseline JAR digest begins with `2def25e09e4e`. The candidate that removes the duplicate read begins with `40ab3cd729ed`. Source and target content digests matched in every run.

| Measure | Baseline, 2 runs | Candidate, 2 runs |
|---|---:|---:|
| CDC catch-up, 12,000 changes | 4.50–4.82 s | 4.42–5.11 s |
| Catch-up after source writes finish | 1.42–1.43 s | 1.48–2.01 s |
| Local journal file size after catch-up | 34.34–34.39 MiB | 34.32–34.39 MiB |

The sample establishes no consistent end-to-end speedup. The measured file size is a final footprint sample. Capacity limits require a separate test.

## In-memory transaction copies and CDC tail latency

Normalization and projection copy the required row images directly and preserve the serialized transaction metadata, barriers and target receipts. Delivery reads the durable journal. Tests cover the 8 MiB read-batch limit, an oversized first transaction, preserving the capture position when quota is exhausted, freeing quota, and reconciling a target commit after a journal acknowledgment fails.

The runs used Docker Desktop on an Apple M1 Pro, MySQL 8.4.13, PostgreSQL 17.12, Temurin 21, a local journal, one CPU and 1 GiB per container, and a 256 MiB worker heap. Test order was baseline, candidate, candidate, baseline. The JAR SHA-256 prefixes were `77e0a6d21ecc` and `3390ae73873f`. Every run started with 10,000 rows of 256 bytes, verified 12,000 incremental changes and measured a burst of 200 single-row commits. Source and target content digests matched after snapshot, CDC and the burst in all four runs. The first baseline partly overlapped the candidate build. The final baseline caught up in 6.53 seconds. [Database benchmark](../../../tests/benchmark.py)

| Metric | Baseline, two runs | Candidate, two runs |
|---|---:|---:|
| Catch-up for 12,000 changes | 6.53–7.27 s | 4.91–4.96 s |
| CDC changes per second | 1,650–1,838 | 2,420–2,442 |
| Single-row burst p95 | 7.23–7.56 s | 4.31–5.17 s |
| Single-row burst p99 | 7.29–7.66 s | 4.52–5.30 s |
| Final local journal file | 46.23–48.35 MiB | 46.27–46.30 MiB |

Burst latency includes queueing from MySQL statement start to PostgreSQL commit. The journal file size is disk usage at the end of sampling. Results apply to this workload.

A separate run with an external PostgreSQL journal passed content checks for a 2,000-row snapshot, 2,400 incremental changes and 100 single-row burst transactions. The PostgreSQL native-type fixture also created a task with the baseline JAR, killed the Worker and resumed on the candidate JAR. It compared task fingerprints, generation and receipt sequences across the restart.

A separate projection benchmark used one transaction with 500 updates and a destination that selected 250. Across five measured windows, the median fell from 1.369 ms to 0.020 ms per projection. Median per-projection thread allocation fell from about 3.56 MiB to 86.7 KiB. The projected content digest matched. Run `java -Xms128m -Xmx256m -XX:ActiveProcessorCount=2 -cp <artifact.jar> tests/TransactionProjectionBenchmark.java` on JDK 21 to reproduce it. [Projection benchmark](../../../tests/TransactionProjectionBenchmark.java)

## Backpressure with two targets and an independent external journal

Candidate JAR `3390ae73873f` ran with a MySQL 8.4.13 source, a separate PostgreSQL 17.12 journal, two PostgreSQL 17.12 targets and a Worker. Each container had 2 CPUs and 1 GiB with a 256 MiB Worker heap. The fixture used 32 mapped databases and 64 initial rows. With one target paused, the source committed 24 transactions containing 768 updates. The online target applied the three durable transactions, the paused target remained at acknowledgment 0, and 21 transactions remained to be captured from the source.

| Check | Result |
|---|---|
| Durable capture and acknowledgments | Over 60.20 seconds and 91 observations, capture held at sequence 3 and the targets held at acknowledgments 0 and 3 |
| Quota and lease | The logical peak was 3,244,602 bytes against a 3,538,944-byte quota. The Worker renewed its lease, and the three retained raw transactions matched the source GTIDs in order |
| Forced restart | After SIGKILL, both targets reached acknowledgment 24 in 18.40 seconds. The fingerprint, journal generation and snapshot IDs matched across restart. The lease epoch advanced from 1 to 2 |
| Order and collection | All 24 journal receipts matched source GTIDs in order, both final target receipt hashes matched, and all 64 rows matched byte for byte. Pending logical bytes reached zero after collection of the raw and normalized payloads |

Run `python3 tests/catalog-benchmark.py --slow-target --fanout --hold-seconds 60 --artifact runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar --output target/catalog-fanout` from the repository to reproduce the test. [Fixture](../../../tests/catalog-benchmark.py)

## Sustained writes and phase timing

The fixture used 12 database mappings, 8,192 payload bytes per row, an independent journal and two PostgreSQL targets on the same Docker VM. The first run with JAR `748cbf70f88c` wrote for 313.50 seconds and committed 1,200 transactions with 14,400 changes. Backpressure held for 45.64 seconds while one target was paused. Both targets resumed acknowledgments within 0.93 seconds of unpausing while source writes continued. GTID order, both final receipts, row contents and snapshot IDs matched, and the pending journal drained to zero. The first timing check detected a millisecond-scale discrepancy between JFR and database wall clocks. The queue calculation now uses the worker's monotonic clock and bounds the durable commit by the start and end of the journal append call.

The corrected run with JAR `c461911a3dd8` wrote for 190.75 seconds and committed 720 transactions and 8,640 changes. The worker heap was 256 MiB and every container was capped at 2 CPUs and 1 GiB. Backpressure held for 45.27 seconds, with a sampled logical peak of 1,218,312 bytes against a 1,327,104-byte quota. Both targets resumed acknowledgment within 1.13 seconds of unpausing while the source kept writing. Both reached acknowledgment 720. GTID order, receipts, snapshot IDs and all 24 rows matched, and the pending journal drained to zero.

| Stage, milliseconds | p50 | p95 | p99 |
|---|---:|---:|---:|
| Source commit to journal commit | 213.86 | 41,787.41 | 45,987.44 |
| Successful journal append call | 12.63 | 41.81 | 131.78 |
| Paused target queue bounds | 84.91–101.21 | 231.24–276.61 | 587.54–764.84 |
| Online target queue bounds | 84.76–99.92 | 215.30–246.63 | 395.80–593.14 |
| Apply to paused target | 21.66 | 62.95 | 180.65 |
| Apply to online target | 21.51 | 66.61 | 173.43 |

Each measurement covers 720 transactions. The maximum queue upper bound for the paused target was 47.55 seconds. The percentiles include normal operation, backpressure and recovery for this workload. The full report also covers normalization, projection and journal acknowledgment. Reproduce the run with the database fixture, `--sustained-seconds 180 --hold-seconds 45 --schemas 12` and the JDK 21 `jfr` command. [Measurement procedure](../../en/performance.md#sustained-writes-and-cdc-phase-timing)

## PostgreSQL native type mapping

For a new PostgreSQL-to-PostgreSQL task, set `nativeTypeProfile: postgresql-scalar-v2` on the target in YAML. The profile preserves `SMALLINT`, `INTEGER`, bounded and unbounded `VARCHAR`, and exact precision and scale for standard `NUMERIC(p,s)` declarations. Numeric columns with a negative scale or a scale greater than precision use the existing mappings. Preview, table creation and existing-table validation use the same mapping. The new fingerprint requires a new task or a fresh baseline.

Existing tasks can keep the default mapping or the integer-only `preserveNativeTypes: true` option. The options are mutually exclusive. On PostgreSQL 17.12, the previous JAR (SHA-256 prefix `3b36be3c1482`) completed a snapshot and CDC before its Worker was killed. The candidate JAR (`77e0a6d21ecc`) resumed both target mappings. Fingerprints and generations stayed the same, receipts advanced by one transaction, and the snapshot ran once. The new profile passed a same-version crash and restart test. Database coverage included integer limits, long multibyte strings, nulls, trailing spaces, numeric precision, and incremental inserts, updates and deletes. [Database verification script](../../../tests/postgres-native-type-pairing.py)

## MySQL native type mapping

For a new MySQL-to-MySQL task, set `nativeTypeProfile: mysql-scalar-v1` on the target in YAML. The profile preserves standard signed and unsigned integers, signed `DECIMAL(p,s)`, `BINARY(n)` and `VARBINARY(n)`. Existing target columns must match the type and applicable parameters. Integers with display widths, including `TINYINT(1)`, `ZEROFILL`, character sets, collations and temporal types use the default mapping. The option changes the task fingerprint and applies to new tasks or a fresh baseline. [MySQL integer types](https://dev.mysql.com/doc/refman/8.4/en/integer-types.html) · [MySQL fixed-point types](https://dev.mysql.com/doc/refman/8.4/en/fixed-point-types.html)

Named profiles select the mapping using the task's source product. Historical MySQL schemas retain `InnoDB` as their storage engine. The shared row representation, journal format and default mapping continue to apply. Other product pairings and more native types remain open.

Two independent MySQL 8.4.13 servers and JAR `457db334d827` verified preflight, automatic table creation, reuse of an empty table, incremental inserts, updates and deletes, and restart after SIGKILL. Preflight rejected differences in signedness, type, binary length, decimal precision and scale. Row comparisons covered numeric limits and binary bytes, including `BINARY(4)` primary key predicates. A default-profile task started with JAR `4e9ddf30c2c2` resumed on the new JAR with its fingerprint and generation, advanced by one receipt and kept its original snapshot. [MySQL database fixture](../../../tests/mysql-native-type-pairing.py)

MySQL fixed-length binary row images can omit trailing padding. The native profile pads values to column width for writes and primary key parameters. The default mapping still uses `LONGBLOB`, and the fixture observed that its historical CDC path can omit the trailing zero bytes. CDC replay for fixed-length binary tables without a primary key remains unverified. [MySQL binary types](https://dev.mysql.com/doc/refman/8.4/en/binary-varbinary.html)

## Cross-encoding synchronization

- MySQL 8.4.13 mixed `latin1` and `utf8mb4` columns were copied to PostgreSQL 17.12 UTF8. Baseline JAR `c461911a3dd8` converted five valid `latin1` bytes to U+FFFD during the snapshot. The fix passed CLI preflight, snapshot, incremental inserts, updates and deletes, and restart after SIGKILL. Byte comparisons covered the euro sign, all five C1 characters, Chinese text, NULL, trailing spaces and binary values. [MySQL character set documentation](https://dev.mysql.com/doc/refman/8.4/en/charset-we-sets.html)
- PostgreSQL 17.12 UTF8 was copied to separate LATIN1 and UTF8 targets using `postgresql-scalar-v2`. Both targets passed preflight, snapshot, CDC and restart. A transaction containing a character outside LATIN1 paused that target with `SQLSTATE 22P05`. The earlier update in the same transaction rolled back, the receipt stayed at the preceding transaction, and the UTF8 target continued. [PostgreSQL character set documentation](https://www.postgresql.org/docs/17/multibyte.html)

Both cases checked the fingerprint, generation and receipt sequence across restarts. Previously written U+FFFD values require a source-to-target data check. [Reproduction](../../../tests/sync-character-sets.py)
