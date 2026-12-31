# RM-SDD-026 · Dataset sharding and merge · Acceptance

[Specification](spec.en.md) · [Plan](plan.en.md) · [Tasks](tasks.en.md)

| ID | Pass condition | Status |
|---|---|---|
| AC-RT-01 | Pin defaults, rename, collision refusal, native partitions, negative cross-database buckets and legacy rule serialization. | DONE |
| AC-RT-02 | Freeze explicit physical inputs. Separate merge from distribution. Reject duplicate inputs, implicit merges and duplicate or unknown versioned rule providers. | DONE |
| AC-RT-03 | Bind ordered typed fields. Cover null, missing, empty strings, exact numbers, binary and Unicode. Reject lossy or out-of-range values. | DONE |
| AC-RT-04 | Verify signed minimum, unsigned maximum, golden single and composite vectors, field order and invalid counts. | DONE |
| AC-RT-05 | Exercise unbounded, inclusive, exclusive and adjacent intervals, gap fallback, numeric and string ordering. Reject empty or overlapping ranges at compile time. | DONE |
| AC-RT-06 | Require a zone. Test day, month, year boundary, leap day, DST gap and ambiguity, independent of JVM defaults. | DONE |
| AC-RT-07 | Canonicalize typed members. Reject duplicate assignments. Distinguish null, match, miss and fallback. | DONE |
| AC-RT-08 | Compose month and tenant bucket in order. Select first match by unique priority. Test nesting, misses and error propagation. | DONE |
| AC-RT-09 | Map paths to a connection, database, namespace and table or file partition. Check coverage, naming limits, reserved names and ownership collisions. | DONE |
| AC-RT-10 | Bind fields, zone rules, algorithms, inputs and layout to a plan fingerprint. Restore the original revision only. Test drift refusal and old fingerprints. | DONE |
| AC-RT-11 | Track each input and shard including empty ones. Replay without duplicates. Publish complete batches only after all inputs finish. | DONE |
| AC-RT-12 | Share one plan for snapshot and CDC. Verify ordered inserts, updates, deletes, current state, changelog and empty receipts. | DONE |
| AC-RT-13 | Move changed primary and shard keys by deleting the old identity and writing the new one. Use one local transaction. Reject insufficient old images before writes. | DONE |
| AC-RT-14 | Persist cross-database child receipts. Acknowledge the parent after all succeed. Verify rows after lost responses, takeover and stale retries. | DONE |
| AC-RT-15 | Track evidence by product and mode. Preflight images, DDL, existing targets, constraints and operation intersections. Refuse CDC on snapshot files. | DONE |
| AC-RT-16 | Merge tables within and across databases into one table. Test strict, union and explicit mapping. Read one Parquet dataset and verify counts, fields, provenance and manifest. | DONE |
| AC-RT-17 | Track snapshots and offsets on two instances under one writer lease. Verify pause on input failure, restart, catch-up and stale writer fencing. | DONE |
| AC-RT-18 | Distinguish replay from key conflicts. Test source-qualified and global keys, refusal, priority, version, event time and deletion fallback. | DONE |
| AC-RT-19 | Recover missing images only from a durable checkpoint-consistent index. Test crash recovery, missing index refusal and deletion cleanup. | DONE |
| AC-RT-20 | Preview prefixes, globs, restricted patterns and numeric suffix ranges. Validate new tables or windows before revision changes. Test backfill and rediscovery. | DONE |
| AC-RT-21 | Reuse existing cutovers at an explicit boundary. Check rows, checkpoints, rollback and old revision replay through expansion and contraction. | DONE |
| AC-RT-22 | Collapse under table routing. Configure inputs, fields, conflicts, rules and layout. Test preview, skew, YAML parity, round trip, draft retention and unchanged defaults. | DONE |
| AC-RT-23 | Show input lag, shard distribution, failed positions and reconciliation only when enabled. Identify the rule without exposing values. | DONE |
| AC-RT-24 | Exercise PostgreSQL, one non-PG target, two inputs into one and Parquet publication. Check snapshot to CDC, moves, partial recovery, legacy offsets and default path performance. | DONE |

[Verification](verification.md)
