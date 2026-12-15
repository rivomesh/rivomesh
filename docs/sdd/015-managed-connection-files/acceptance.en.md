# RM-SDD-015 v0.1 · Acceptance

| ID | Acceptance criteria | State |
|---|---|---|
| AC-MF-01 | Administrators can upload, download and archive CA, CSV and JSON files up to 1 MiB. Versions are retained and audited in standalone and Ratis deployments. | DONE |
| AC-MF-02 | The file page shows JDBC examples and the JDBC URL editor inserts a managed file reference into the native certificate parameter. Saving pins the version and rejects duplicate or conflicting parameters. | DONE |
| AC-MF-03 | Validate scoped CA trust, host identity, node takeover and rotation for supported PostgreSQL, openGauss, MySQL, SQL Server and Oracle operations. | PARTIAL |

## Development evidence

- All five JDBC connectors with managed CA support pass tests for the native parameters and previously saved references. PostgreSQL uses the new syntax in Docker host-loss tests. Oracle Thin uses it in TCPS, catalog, SQL, unrelated CA and hostname mismatch tests.
- Type validation follows the selected kind and file content. An approximately 69 KiB JSON upload retains its original bytes even with a .crt filename. A JSON file is rejected as a CA reference.

- `ManagedFilesTest` covers standalone version retention and archive, stale updates, invalid uploads, API permissions and audit, and encrypted Ratis recovery across restart and leader loss. The 1 MiB upload limit and oversized file rejection are exercised.
- `managed-files.test.mjs` verifies the file inventory, current references and version selection in a SQL Server JDBC URL. The console suite checks the first page render, language switching and the five JDBC CA examples.
- Isolated PostgreSQL 17.12, MySQL 8.0 and SQL Server 2022 passed save, connection test, object browsing, administrator SQL, unrelated CA rejection and hostname mismatch rejection. PostgreSQL and SQL Server ran in local Docker. MySQL ran in a disposable local instance.
- After fixture certificate permissions were corrected, openGauss passed connection tests, catalog browsing, and administrator SQL. Both an unrelated CA and a mismatched hostname were rejected. Member-scoped reads, approved writes and rollback with an unrelated CA also passed.
- PostgreSQL 17.12 passed member-scoped reads, pinned reads after CA rotation and archive, submission and review, committed writes, rollback with an unrelated CA, and audit. MySQL 8.4 and SQL Server 2025 passed restricted queries, unrelated CA rejection and pinned reads after archive.
- Real Workers completed snapshots and incremental replication on local Docker PostgreSQL 17.12 and MySQL 8.4.13. MySQL JDBC and binlog used the same pinned CA. Binlog rejected an unrelated CA and a mismatched hostname, then reconnected with the pinned CA. The PostgreSQL sink used the same trust mechanism. Workers kept using the pinned version after a new version with an unrelated CA was uploaded.
- openGauss 7.0.0-RC3 passed snapshots, logical replication, and delivery through an external PostgreSQL journal to a PostgreSQL sink.
- In a local three-voter Ratis test, a Worker started in a clean execution directory after leader loss, obtained the pinned CA from the remaining quorum and resumed from the existing external journal. The Docker fixture uses A and B as execution hosts and C as a voting-only Controller with a data replica. It kills each whole execution container in turn, removing its Controller, Worker and data replica. The surviving quorum supplies the pinned CA, advances the original checkpoint and retains both takeover audit events. The physical cross-host run remains pending.
- Launch checks cover modified projections, incorrect binding roles and unsupported reference locations. Replacing a pinned CA preserves physical connection identity.
- SQL Server 2022 completed a CDC-enabled snapshot and incremental replication to PostgreSQL using pinned CA trust.
- Oracle Free 23.26.4 with Oracle Thin 19.33 passed TCPS connection tests, catalog browsing, administrator SQL, invalid CA and hostname rejection, and Worker snapshot and incremental delivery. Table creation now preserves the target product when selecting column types, correcting ORA-00902. An ordinary connection also passed numeric, Unicode, JSON and keyless table replication. Oracle Thin 23.26.4 passed the same Controller and Worker checks on a private Linux Docker network. The macOS path through the published Docker port still returned ORA-17002 during the TCPS handshake.

### Reproduce managed Ratis takeover

Run the following command in local Docker with the packaged runtime JAR.

```sh
python3 tests/ratis-worker-recovery.py --managed-auto-failover --with-managed-ca --isolated-controllers
```

## Broker connection CAs

The UI tests cover 11 connection profiles. Selecting a CA version must preserve the endpoint and save the pinned reference. Run `node --test --test-name-pattern="connection UI pins" tests/ui/console.test.mjs` to repeat them.

Local Docker source and destination probes accepted the correct CA and rejected the wrong CA for EMQX, Redis Streams, NATS JetStream, RabbitMQ Queue and Stream, ActiveMQ Classic and Artemis, and IBM MQ. Single-endpoint NATS, ActiveMQ Classic and Artemis probes distinguished a rejected CA from a closed port for both roles. If an ActiveMQ driver only reports a network failure, the saved connection probe attempts one additional TLS handshake to the same endpoint without credentials. These checks do not establish end-to-end replication for every product.

Kafka passed TLS replicated partition failover and receipt recovery. Pulsar passed wrong CA, hostname mismatch, JWT, publication, readback and history checks after restart. If Docker storage is low, pass `--host-data` to `tests/pulsar-tls-run.py` for disposable host storage.

Use JDK 21 and the full distribution to check hostname mismatch and closed ports. The fixture listens on loopback only.

```sh
(
  set -e
  work=$(mktemp -d)
  trap 'rm -rf "$work"' EXIT
  jar=runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar
  javac -cp "$jar" -d "$work" tests/messaging/BrokerTlsDiagnostics.java
  java -cp "$jar:$work" io.github.rivomesh.platform.BrokerTlsDiagnostics "$work"
)
```
