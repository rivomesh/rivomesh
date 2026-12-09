# PostgreSQL Text Profile

`RIVOMESH_PG_TEXT` is a standalone JDBC target Provider for PostgreSQL 17 UTF-8 primary databases. It uses the shared transactional PostgreSQL writer. The module supplies endpoint validation, schema discovery, database identity, receipt layout checks and bounded-string type mapping. The product profile has its own PNG.

Build with Java 21 and the public API artifact.

```sh
mvn -B -s build/settings.xml -pl connector-api -am install
mvn -B -s build/settings.xml -f connectors/products/relational/postgresql/profiles/text/pom.xml package
```

Install the Provider JAR on the trusted Controller and Agent classpaths. Independent Workers inherit the executor classpath. The core supplies the PostgreSQL driver. This compatibility profile also delegates writing to the PostgreSQL product Provider. The bundled distribution includes that Provider. For the external-products core, install the PostgreSQL product JAR alongside this one.

```sh
java -cp 'rivomesh-app.jar:rivomesh-postgres-text-provider-0.1.0-SNAPSHOT.jar' \
  io.github.rivomesh.Main check pipeline.yml
```

Example target in a V1 task using a local H2 journal:

```yaml
targets:
  - id: pgtext
    product: RIVOMESH_PG_TEXT
    connectorKind: JDBC
    url: jdbc:postgresql://database.example:5432/app?sslmode=verify-full
    username: sync_target
    password: ${SYNC_TARGET_PASSWORD}
    metadataSchema: sync_meta
    mappings:
      sales: replicated_sales
    connectorOptions:
      textStorage: TEXT
```

The option accepts `TEXT` or `VARCHAR`. It contributes to the configuration fingerprint because it changes the physical schema. Use the same option and retain the native receipt schema when restarting a task. The profile supports snapshot and snapshot plus incremental tasks with schema creation. The console can browse the current database and visible schemas.

For another profile, add its Maven module, a `JdbcTargetProvider` implementation, the `META-INF/services` declaration and optionally an owned PNG. Verify both preview and native DDL for each type difference. Verify that a changed endpoint or physical option cannot reuse the old receipt. The icon was created for this repository.
