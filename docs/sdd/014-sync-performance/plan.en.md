# RM-SDD-014 v0.1 · Synchronization performance and native type fidelity · Plan

Establish throughput and recovery baselines, then optimize JDBC snapshot writes. Use separate repeatable comparisons for CDC and same-engine type fidelity.

Start native type fidelity with a same-dialect path whose column definitions, character sets and precision can be compared against native catalogs. Verify existing target tables and tables created by the task separately. Enable the new path explicitly. Existing tasks keep their fingerprints, checkpoints, mappings and target receipts.

Compare CDC runs with an identical workload and resource limits. Measure journal writes, target queueing and apply time to locate the bottleneck before changing it. Any memory acceleration must pass a Worker crash test that resumes from the original checkpoint.

Reduce repeated conversion within the durable batch first. Compare serialized results for filtering, normalization and receipts. Record bulk catch-up, single-row burst tail latency and source and target content digests. Verify both the 8 MiB read-batch boundary and an oversized first transaction. Test quota exhaustion separately to verify checkpoint and space reclamation.

Use an independent external journal and two destinations for the quota check. Pause one destination while the online destination applies the durable prefix. Observe lease renewal, the capture checkpoint and retained transactions during backpressure. After a forced restart, verify GTID order, target receipts and payload collection.

For sustained load, pause one destination after both have acknowledged writes. Keep source writes running through recovery. Correlate opt-in JFR events by durable sequence. Compare native database timestamps for source-to-journal latency and use the worker's monotonic clock to bound target queueing. Report percentiles for successful stages and verify each target's sample count, transaction order and final content.
