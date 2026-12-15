# RM-SDD-015 v0.1 · File management and connection trust

The file directory accepts PEM/CRT CA bundles, UTF-8 CSV and UTF-8 JSON up to 1 MiB. Uploading a new version checks the expected current version. Archived versions remain downloadable. Permanent deletion is outside this release. Administrators manage files for the current deployment. Existing audit records file and connection operations.

The file page provides CA reference examples for supported JDBC products. The JDBC editor sets the driver’s native CA parameter to `rivomesh://files/<UUID>@<version>`. Use `sslrootcert` for PostgreSQL, openGauss and GaussDB, `trustCertificateKeyStoreUrl` for MySQL, MariaDB, OceanBase, Percona Server, PolarDB and TiDB via Connector/J, `trustStore` for SQL Server, and `javax.net.ssl.trustStore` for Oracle. The execution node resolves the pinned CA and prepares PEM or a temporary trust store for the driver. Existing `rivomeshCa=<UUID>@<version>` references remain readable. Operations without integration must reject managed references. Existing mounted TLS remains supported. CSV preview and import follow separately.

- **MF-01** Administrators can upload, download and archive CA, CSV and JSON files up to 1 MiB. Versions are retained and audited in standalone and Ratis deployments.
- **MF-02** The file page shows JDBC examples and the JDBC URL editor inserts a managed file reference into the native certificate parameter. Saving pins the version and rejects duplicate or conflicting parameters.
- **MF-03** Validate scoped CA trust, host identity, node takeover and rotation for supported PostgreSQL, openGauss, MySQL, SQL Server and Oracle operations.

## Available operations

Connection tests, object browsing, administrator SQL, and applicable restricted queries and controlled writes use a pinned CA. Restricted queries verify login, grants and catalog scope. Controlled writes verify the submitter, approver and current revision. Tasks use a saved connection revision to pin the CA for PostgreSQL, openGauss, MySQL and SQL Server sources, the five JDBC destinations, and PostgreSQL and MySQL external journals. The execution node grants its Worker access to the pinned version for the authorized task projection. The Worker removes the grant file after reading it. MySQL binlog uses the same trust root and verifies server identity. Unresolved references are rejected before JDBC use. Archive retains existing references.

## Choose a CA for a broker connection

In Connections, add or edit a connection, enable the source or destination role and enter a TLS endpoint. For Kafka select SSL or SASL_SSL. Choose a CA file and version or upload one, insert the reference, then save and test the connection. Select the saved connection in the task. Each role pins a version independently. Uploading a new version leaves existing pins unchanged. Re-enter credentials when changing trust.

Kafka, Pulsar (`pulsar+ssl://`), RabbitMQ (`amqps://`, `rabbitmq-stream+tls://`), NATS JetStream (`tls://`), EMQX (`mqtts://`), ActiveMQ Classic (`activemqs://`), Artemis (`artemiss://`), Redis Streams (`rediss://`), IBM MQ (`ibmmqs://`).

Use `rivomesh://files/<UUID>@<version>` for server trust only. Do not upload client private keys.
