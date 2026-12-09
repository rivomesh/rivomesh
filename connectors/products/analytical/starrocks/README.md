# StarRocks connector

The default runtime includes `io.github.rivomesh:rivomesh-starrocks-connector`. The module registers its snapshot source and publisher through `CatalogSnapshotProvider`. The provider declares the JDBC connection profile, SQL workspace dialect, console hints and logo. It also owns the connection catalog, native structure queries, business views and publication receipts. The source uses the shared JDBC snapshot reader in `connector-api`. The runtime owns the SQL workspace, journal and Worker lifecycle.

- The StarRocks 3.5.8 source profile reads internal OLAP tables and performs full snapshots into PostgreSQL.
- The StarRocks 3.5.8 target profile publishes PostgreSQL snapshots through views after a table completes. It uses native part and seal receipts to resume publication.
- Existing V1 configurations keep their `STARROCKS` product ID and journal identity. The runtime supports local H2 and external PostgreSQL journals for this profile. Its V1 compatibility catalog recognizes existing configurations even when the module is absent, so task execution can report a missing provider.

Use [the native fixture](../../../../tests/starrocks-native.py) to build an interrupted job with the previous runtime and resume it with the candidate runtime. It also exercises saved connections, the catalog and SQL workspace.
