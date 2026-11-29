# Oracle destination

Provision the destination user and schema in a writable AL32UTF8 PDB and set its tablespace quota. Use separate business and receipt schemas. Grant the writer the required creation and data privileges on both schemas, or have the DBA pre-provision the objects and grant object-level permissions. Install an external Oracle JDBC driver on the JDK 21 Agent. [Task example](../../config/oracle-target-v1.yml)

The current projection includes NUMBER with up to 38 digits, numeric Boolean values, Unicode and JSON text. Strings up to 1,000 characters use VARCHAR2 with character semantics. Wider text and JSON use CLOB. Oracle collapses an empty string to NULL, so the writer pauses when a value needs to preserve the difference. Text identity keys, constraints and uncovered types require a migration plan. Business rows and receipts commit in the same PDB and recovery uses the original receipt.

The profile covers 19c, 21c and 26ai. Native qualification is recorded per version. [Compatibility matrix](compatibility.md)

MySQL 8.4.13 to Oracle 26ai Free 23.26.4.0.0 passed the local PDB fixture for auto-creation, key movement, keyless duplicates, Worker restart and an atomic SQL rollback/retry. [Recorded evidence](../verification/first-release-connectors.json)

## Save and inspect an Oracle TCPS connection

Choose **Oracle** and enable **Destination** on the connection. Enter a single DNS hostname, port and PDB service, for example `jdbc:oracle:thin:@tcps://oracle.example:2484/FREEPDB1`. Supply the database username and password separately. Set **Business schema** when the approved objects are in a different schema. The registry adds both strict server-identity flags to the saved address, so a later edit can use the same short URL without re-entering the password. Keep driver options and wallet paths in the executor configuration.

Install the external Oracle JDBC driver and put the certificate for the server wallet in the JVM's trust store. For a PKCS#12 store, configure the standard `javax.net.ssl.trustStore`, `javax.net.ssl.trustStoreType=PKCS12`, and store password in the executor's protected Java configuration. The executor verifies the trust chain and server hostname for the login test and catalog reads. The profile was tested with Oracle 26ai Free `23.26.4.0.0`, Oracle JDBC `19.33.0.0`, JDK 21 and TLS 1.2, using a separate account with SELECT on an approved PDB table. [Oracle TLS configuration](https://docs.oracle.com/en/database/oracle/oracle-database/26/dbseg/configuring-transport-layer-security-encryption.html) · [Reproducible native fixture](../../tests/oracle-tcps-free-native.py)

When a test reports `CONNECTION_TLS_REJECTED`, check the certificate's hostname and the trust store on the node that executes the probe. For Oracle source configuration and CDB/PDB prerequisites, see the [Oracle source guide](oracle-source.md).

## Adopt existing tables for changes-only delivery

The preloaded-table profile was verified on MySQL 8.4.13 and Oracle 26ai Free 23.26.4.0.0. Select **Changes only** or set `syncMode: INCREMENTAL_ONLY` for an Oracle 23-series PDB. Use ordinary unpartitioned tables with an enabled, validated, nondeferrable primary key. Triggers, foreign keys, row policies, extra UNIQUE or CHECK constraints, defaults, virtual columns, hidden columns and identity columns require a separate plan.

Grant direct SELECT on each cross-schema business table so Oracle can obtain its native exclusive lock. The account also needs read access to `LBACSYS.DBA_OLS_STATUS` and `SYS.DBA_CONSTRAINTS`, `DBA_TRIGGERS`, `DBA_POLICIES`, `DBA_XS_APPLIED_POLICIES` and `REDACTION_POLICIES`. OLS was disabled in the verified PDB. Preload rows that match the original source snapshot. When a concurrent lock clears, the same task retries the original snapshot and keeps its receipts. [Native fixture](../../tests/oracle-target-run.py)
