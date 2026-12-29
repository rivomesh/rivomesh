# SAP HANA

The product module provides SAP HANA full snapshots and the JDBC catalog and SQL workspace. V1 tasks keep their `SAP_HANA` source ID and `jdbc` options. HANA Express 2.00.089.06 with ngdbc 2.25.9 passed native source, destination and SQL workspace tests. Incremental capture requires a single primary-key table and a transactional outbox maintained by the application. Writes outside the outbox are invisible. Snapshot and incremental delivery accepts MySQL or PostgreSQL sources and fresh tables. Use a dedicated schema. Qualify other editions, versions and topologies separately.

The module uses `ServiceLoader` for its database source, JDBC target and JDBC workspace. Deployments using the external products distribution install this module JAR alongside the core. The worker and control plane also need the SAP HANA JDBC driver (`ngdbc`) at execution time.

## Compatibility check

Run `tests/verify.py --help` for the artifact arguments. The check compares the same snapshot and workspace fixture on the previous bundled release, the current bundled release, and the current external core with the product JAR installed. It also verifies the missing-provider error with that same core. The JDBC fixture uses H2. The separate native test uses a disposable HXE tenant with a loopback-only SQL port, a randomized credential and a PostgreSQL receiver.

After accepting the SAP license for the test, run from the repository root with the images already present. Add `--rosetta` only for Docker Desktop emulation where the HXE daemon fails to launch its registered tenant service.

```sh
python3 tests/fixtures/workspace/relational_roundtrip.py python3 tests/fixtures/workspace/hana_matrix.py "$APP_JAR" "$NGDBC_JAR" --agree-to-sap-license
```

The test checks row and column table CRUD through the HTTP controller, decimal pagination, snapshot positions, ordered inserts, updates and deletes, restart, gap refusal and target receipts. It never connects to an existing tenant.
