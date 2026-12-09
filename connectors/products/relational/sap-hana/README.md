# SAP HANA

The product module provides SAP HANA full snapshots and the JDBC catalog and SQL workspace. V1 tasks keep their `SAP_HANA` source ID and `jdbc` options. The source is experimental and the SQL workspace is available. Incremental capture and destination writes remain on the roadmap.

The module uses `ServiceLoader` for its database source and JDBC workspace. Deployments using the external products distribution install this module JAR alongside the core. The worker and control plane also need the SAP HANA JDBC driver (`ngdbc`) at execution time.

## Compatibility check

Run `tests/verify.py --help` for the artifact arguments. The check compares the same snapshot and workspace fixture on the previous bundled release, the current bundled release, and the current external core with the product JAR installed. It also verifies the missing-provider error with that same core. The JDBC fixture uses H2. Native SAP HANA qualification is pending.
