# Apache HBase replication

The application uses Stargate. The optional RegionServer plugin is a separate Java 8 artifact. The native test uses HBase 2.1.3. Qualify other versions separately.

## Capture from the WAL

Use a single-region table with one visible version per column, no TTL and replication scope GLOBAL for every family. Table names must start with an ASCII letter and contain at most 56 letters, digits or underscores. Reserve the rm_cdc_ prefix. Use normal WAL durability, server timestamps and one row per edit. Do not use bulk loading, explicit historical timestamps, version-specific deletes, ACL tags, schema changes, split or merge. The bridge stops acknowledging unsupported edits or region changes. Watch peer backlog and retained WAL disk usage. A growing backlog requires operator investigation before resuming. Skipped WAL writes cannot be captured.

1. Build against the exact server distribution using a JDK with --release 8. Install the JAR on the HBase classpath of the master, RegionServers and administrative client, and restart those services according to site procedures.

   ```sh
   HBASE_HOME=/opt/hbase ./replication/build.sh rivomesh-hbase-wal.jar
   ```

2. Stop all writers, drain outstanding mutations and keep them stopped through the RivoMesh snapshot. Choose an unused epoch for the replication peer. Check the target namespace for name collisions and provision space for the latest state and immutable events. Run once on the administrative client.

   ```sh
   hbase io.github.rivomesh.hbase.replication.SeedFeed default:orders load01 --writes-paused
   ```

   SeedFeed flushes the source and rolls its server WAL, creates default:rm_cdc_orders, scans current rows to initialize their before images, writes head and registers the serial peer rivomesh_load01. It refuses to reuse an existing feed. An interrupted initialization requires operator inspection of both peer and table before retry. Never mix application-published and plugin-published events. Restrict access to the feed as it contains complete business data. Retain events through every required recovery position. No automatic event pruning is performed.

3. Confirm the peer is enabled and healthy. Select only the business table as source and PostgreSQL with new tables as destination. Choose snapshot plus incremental. Resume writers only after the snapshot is sealed and incremental capture is active. Existing application feeds remain supported without the plugin.

## PostgreSQL to HBase

Create one dedicated rm_<lowercase source table> table per mapping with only the rm family, no expiration and a single RivoMesh writer. Select snapshot plus incremental only for primary-key tables with complete row images. Each encoded cell is capped at 256 KiB.

The snapshot namespace is rm-<generation digest>-<table digest>-<snapshot digest>. The live row suffix is -live-<SHA256 of the ordered JSON array of primary-key strings>. Column rm:data contains the JSON array of typed wire cells in schema order. A primary-key update removes the old row and puts the new row. Live rows may show intermediate state during a batch or recovery.

For committed reads, consume the immutable snapshot parts only after their seal. Incremental rows use rm-<generation digest>-tx-<20 digit sequence>-<10 digit ordinal>-<key digest>. Each version points to its coordinator table and seal. Validate the seal hash and count and apply all versions in ordinal order. Deletes are represented by tombstones. Replay of an interrupted batch restores the live rows before publishing the seal and advancing the journal. Reject conflicting content and sequence gaps. This protocol does not provide cross-row HBase transactions or mutate existing business families.

## Isolated verification

Run tests/fixtures/workspace/hbase_wal.py and hbase_workspace.py with the packaged application JAR. Both use temporary Docker instances. The WAL probe installs its own plugin, registers a real serial replication peer, seeds an existing row and reads five mutations through the application adapter.

### Upgrading WAL capture

Legacy WAL checkpoints shared the application feed's ordered-feed-v1 mode.
Do not reuse them for wal-feed-v1 or rewrite the checkpoint. Quiesce writers,
retain the old journal, use SeedFeed with a fresh epoch and HBASE_WAL_V1 at
sequence zero, then rebuild and verify the snapshot baseline before resuming
writes. Never overwrite an unmarked head. Application feeds retain ordered-feed-v1.

## Native cell peer

For a same-cluster native copy, use the separate RegionServer plugin with a serial peer restricted to the source table. Set `rivomesh.nativeTarget` to the dedicated destination and `rivomesh.sourceRegion` to the source region's encoded name. See `tests/fidelity/routes/CellRoute.java` for registration. Without these settings the existing one-version projection above still applies.

Pause writers, check both descriptors with `NativeCells.check`, seed the empty destination with `NativeCells.snapshot`, then enable the peer before releasing writers. Each table must stay in one region, with matching families and version limits, no TTL, global replication scope on the source and local on the destination. The native path preserves explicit cell timestamps and version, column and family deletes. Require one row per edit, no tags, no concurrent destination writers and no reuse of a timestamp with different data. For an ordered append publisher, submit each complete row to `NativeCells.apply` and advance the publisher's cursor only after the mutation succeeds. This interface takes native cells, not projected JSON rows.
