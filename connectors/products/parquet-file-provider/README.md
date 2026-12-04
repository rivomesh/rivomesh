# Apache Parquet file snapshot Provider

This module owns the mounted Parquet source, target and read-only workspace for product `PARQUET`. The runtime supplies the journal, leases and single-file SQL validation. DuckDB runs in memory with extension autoload disabled, and workspace SQL runs with external access disabled after the selected file is loaded.

The default runtime distribution includes the Provider. The external runtime assembly uses `-Drivomesh.parquet.external=true`. To supply the Provider to that runtime, install the matching `rivomesh-connector-api` artifact, then build this Maven module with Java 21.

```sh
mvn -B -s build/settings.xml -f connectors/products/parquet-file-provider/pom.xml package
```

Add the resulting Provider JAR and its DuckDB JDBC 1.5.6.0 dependency to the Controller, Agent and Worker classpaths. The runtime discovers `SnapshotFileProvider` through `ServiceLoader`. Set `RIVOMESH_PARQUET_ROOT` on each execution node that handles the mounted connection. The default root is `data/parquet`.

The source reads document files with `record_id` and `document` UTF-8 columns. The target writes document tables and supported keyed relational PostgreSQL tables. The workspace can list files and run a bounded read-only `SELECT` against one file. Existing V1 configurations, mount-root settings, output names, durable ownership and publication receipts remain usable.
