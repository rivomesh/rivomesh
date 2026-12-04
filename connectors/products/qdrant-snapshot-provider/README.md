# Qdrant snapshot Provider

This module preserves the existing `QDRANT` product as `qdrant-snapshot-v1`. The standard distribution includes it. A core packaged with `-Drivomesh.nativeSnapshot.external=true` discovers this JAR through `ServiceLoader`. Put the same Provider JAR on the controller and Worker classpaths.

Build with JDK 21 from the repository root.

```sh
mvn -pl connector-api -am -DskipTests install
mvn -f connectors/products/qdrant-snapshot-provider/pom.xml package
mvn -pl runtime -am -Drivomesh.nativeSnapshot.external=true -DskipTests package
```

Use the shaded external-native core and the standalone Provider to start the controller or an independent Worker.

```sh
CORE=runtime/target/rivomesh-app-0.1.0-SNAPSHOT-external-native-snapshots.jar
PROVIDER=connectors/products/qdrant-snapshot-provider/target/rivomesh-qdrant-snapshot-provider-0.1.0-SNAPSHOT.jar
java -cp "$CORE:$PROVIDER" io.github.rivomesh.Main serve platform.yaml
java -cp "$CORE:$PROVIDER" io.github.rivomesh.Main check task.yaml
java -cp "$CORE:$PROVIDER" io.github.rivomesh.Main run task.yaml
```

The V1 contract supports standalone Qdrant 1.16.x full snapshots in both directions with PostgreSQL. A source selects concrete, quiesced collections in the `collections` scope. A target accepts one mapping prefix and publishes each snapshot through its own alias after durable receipts have been written. Each collection uses one dense Float32 vector and Dot distance. Qdrant retains unsigned 64-bit or UUID point IDs and JSON object payloads. Keep the existing task's `qdrant.dimensions` setting from 1 to 4096 and its existing namespace, alias and receipt metadata when resuming. An authenticated source or query workspace uses a read-only API key. An authenticated target uses a write-capable API key. The saved connection's credential is sent in the `api-key` header.

The native fixture starts disposable Qdrant 1.16.3 and PostgreSQL 17.12 servers. It checks local and external journals, old-to-new source checkpoint and target receipt recovery, and fresh snapshots in both directions.

```sh
python3 tests/qdrant-snapshot-provider.py --java "$JAVA_HOME/bin/java" \
  --previous /path/to/pre-provider-core.jar --core "$CORE" --provider "$PROVIDER" \
  --output target/qdrant-snapshot-verification
```
