# RM-SDD-026 · Dataset sharding and merge · Specification

[Plan](plan.en.md) · [Tasks](tasks.en.md) · [Acceptance](acceptance.en.md)

Frozen scope of 20 P0 and 4 P1 items. Keep defaults unchanged.

- **RT-01 Legacy baseline** Pin defaults, rename, collision refusal, native partitions, negative cross-database buckets and legacy rule serialization.
- **RT-02 Dataset and rule contracts** Freeze explicit physical inputs. Separate merge from distribution. Reject duplicate inputs, implicit merges and duplicate or unknown versioned rule providers.
- **RT-03 Field encoding** Bind ordered typed fields. Cover null, missing, empty strings, exact numbers, binary and Unicode. Reject lossy or out-of-range values.
- **RT-04 Modulo and hash** Verify signed minimum, unsigned maximum, golden single and composite vectors, field order and invalid counts.
- **RT-05 Range** Exercise unbounded, inclusive, exclusive and adjacent intervals, gap fallback, numeric and string ordering. Reject empty or overlapping ranges at compile time.
- **RT-06 Time windows** Require a zone. Test day, month, year boundary, leap day, DST gap and ambiguity, independent of JVM defaults.
- **RT-07 List** Canonicalize typed members. Reject duplicate assignments. Distinguish null, match, miss and fallback.
- **RT-08 Composition** Compose month and tenant bucket in order. Select first match by unique priority. Test nesting, misses and error propagation.
- **RT-09 Physical layout** Map paths to a connection, database, namespace and table or file partition. Check coverage, naming limits, reserved names and ownership collisions.
- **RT-10 Revision and restore** Bind fields, zone rules, algorithms, inputs and layout to a plan fingerprint. Restore the original revision only. Test drift refusal and old fingerprints.
- **RT-11 Snapshot delivery** Track each input and shard including empty ones. Replay without duplicates. Publish complete batches only after all inputs finish.
- **RT-12 CDC delivery** Share one plan for snapshot and CDC. Verify ordered inserts, updates, deletes, current state, changelog and empty receipts.
- **RT-13 Row moves** Move changed primary and shard keys by deleting the old identity and writing the new one. Use one local transaction. Reject insufficient old images before writes.
- **RT-14 Partial commits** Persist cross-database child receipts. Acknowledge the parent after all succeed. Verify rows after lost responses, takeover and stale retries.
- **RT-15 Capability checks** Track evidence by product and mode. Preflight images, DDL, existing targets, constraints and operation intersections. Refuse CDC on snapshot files.
- **RT-16 Single-source merge** Merge tables within and across databases into one table. Test strict, union and explicit mapping. Read one Parquet dataset and verify counts, fields, provenance and manifest.
- **RT-17 Multiple sources** Track snapshots and offsets on two instances under one writer lease. Verify pause on input failure, restart, catch-up and stale writer fencing.
- **RT-18 Identity and conflicts** Distinguish replay from key conflicts. Test source-qualified and global keys, refusal, priority, version, event time and deletion fallback.
- **RT-19 Identity index** Recover missing images only from a durable checkpoint-consistent index. Test crash recovery, missing index refusal and deletion cleanup.
- **RT-20 Discovery** Preview prefixes, globs, restricted patterns and numeric suffix ranges. Validate new tables or windows before revision changes. Test backfill and rediscovery.
- **RT-21 Resharding** Reuse existing cutovers at an explicit boundary. Check rows, checkpoints, rollback and old revision replay through expansion and contraction.
- **RT-22 Wizard and YAML** Collapse under table routing. Configure inputs, fields, conflicts, rules and layout. Test preview, skew, YAML parity, round trip, draft retention and unchanged defaults.
- **RT-23 Diagnostics** Show input lag, shard distribution, failed positions and reconciliation only when enabled. Identify the rule without exposing values.
- **RT-24 End-to-end acceptance** Exercise PostgreSQL, one non-PG target, two inputs into one and Parquet publication. Check snapshot to CDC, moves, partial recovery, legacy offsets and default path performance.
