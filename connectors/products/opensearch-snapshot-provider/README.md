# OpenSearch snapshot provider

The provider keeps the existing `OPENSEARCH` product identifier and V1 task configuration. It supports OpenSearch 2.19.x as a snapshot source with a PostgreSQL target and as a snapshot target with a PostgreSQL source. A source configuration selects concrete indexes in the `indices` namespace. Their native index UUIDs are part of the source identity. The source exposes each document as `doc_id` and `document`.

A target receives tables keyed by `doc_id` with a non-null JSON `document` column. After all parts are written, it write-blocks the physical index, verifies the exact document count and publishes the read alias `<prefix>__<table>`. Keep the physical index and its `rivo-os-<prefix>-receipts` index to resume against the original journal. Both local H2 and external PostgreSQL journals are supported for this snapshot profile.

## Build and load

Use JDK 21 and the matching public connector API version. From the repository root, install the API and build the independent provider.

```sh
mvn -pl connector-api -am install
mvn -f connectors/products/opensearch-snapshot-provider/pom.xml package
```

The default distribution packages the provider. If you build the runtime with `-Drivomesh.nativeSnapshot.external=true`, add the standalone JAR to the Controller, Agent and Worker classpaths wherever OpenSearch tasks are configured or run. For a command-line preflight, put both JARs on the classpath.

```sh
java -cp rivomesh-app.jar:rivomesh-opensearch-snapshot-provider-0.1.0-SNAPSHOT.jar \
  io.github.rivomesh.Main check task.yaml
```

## Verify replay on native services

The [native fixture](../../../tests/opensearch/verify-snapshot-provider.py) starts isolated OpenSearch 2.19.3 and PostgreSQL 17.12 containers. It interrupts the previous runtime at the retained source snapshot and at two target receipt boundaries, then starts the new runtime against the same journal and physical indexes. It also checks fresh native capture, target publication and bounded workspace operations.

```sh
python3 tests/opensearch/verify-snapshot-provider.py \
  --java /path/to/jdk-21/bin/java \
  --legacy /path/to/pre-provider-rivomesh-app.jar \
  --candidate /path/to/current-rivomesh-app.jar \
  --output target/opensearch-provider-proof
```

For an external assembly, pass the runtime archive and the standalone provider archive as two `--candidate` arguments.
