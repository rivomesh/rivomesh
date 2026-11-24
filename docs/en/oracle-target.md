# Oracle destination

Provision the destination user and schema in a writable AL32UTF8 PDB and set its tablespace quota. Use separate business and receipt schemas. Grant the writer the required creation and data privileges on both schemas, or have the DBA pre-provision the objects and grant object-level permissions. Install an external Oracle JDBC driver on the JDK 21 Agent. [Task example](../../config/oracle-target-v1.yml)

The current projection includes NUMBER with up to 38 digits, numeric Boolean values, Unicode and JSON text. Strings up to 1,000 characters use VARCHAR2 with character semantics. Wider text and JSON use CLOB. Oracle collapses an empty string to NULL, so the writer pauses when a value needs to preserve the difference. Text identity keys, constraints and uncovered types require a migration plan. Business rows and receipts commit in the same PDB and recovery uses the original receipt.

The profile covers 19c, 21c and 26ai. Native qualification is recorded per version. [Compatibility matrix](compatibility.md)

MySQL 8.4.13 to Oracle 26ai Free 23.26.4.0.0 passed the local PDB fixture for auto-creation, key movement, keyless duplicates, Worker restart and an atomic SQL rollback/retry. [Recorded evidence](../verification/first-release-connectors.json)
