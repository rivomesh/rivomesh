# HTTP Receipt Receiver example

`RIVOMESH_HTTP_RECEIPT` is an external message destination for the `HTTP_RECEIPT_V1` receiver protocol. Its task option `receiptNamespace` selects a durable, exclusively bound receiver namespace. A saved connection supplies the receiver origin and can supply a bearer credential. The profile covers MySQL and PostgreSQL row changes, snapshot plus incremental synchronization and a local journal. The acceptance fixture exercises MySQL.

Build with Java 21 from the repository root.

```sh
mvn -B -s build/settings.xml -pl connector-api -am install
mvn -B -s build/settings.xml -f connectors/products/messaging/http-receipt/pom.xml package
```

Deploy the independently built Provider JAR on the classpath of trusted Controller and Agent processes. The Agent passes its classpath to the Worker. Use the same core JAR in both launches. Install matching Provider versions on the Controller and on every executor assigned these tasks. A saved task whose executor lacks the Provider stops at configuration loading and can resume after the required JAR is restored. Protect the JAR and its dependencies as executable deployment artifacts.

```sh
java -cp 'rivomesh-app.jar' io.github.rivomesh.Main serve platform.yml
java -cp 'rivomesh-app.jar:rivomesh-http-receipt-provider-0.1.0-SNAPSHOT.jar' \
  io.github.rivomesh.Main serve platform.yml
```

The receiver exposes a read-only capabilities query, exclusive namespace ownership, and idempotent event PUT and receipt GET by stable event ID. A publication is confirmed after a successful receipt with the expected payload hash. Reconnecting workers check receiver identity and the preceding receipt before advancing. The local fixture limits plaintext HTTP to loopback. A deployment using TLS must trust its receiver's certificate. Downstream processing depends on the receiver implementation.

Example target entry for a V1 CLI task:

```yaml
targets:
  - id: receiver
    product: RIVOMESH_HTTP_RECEIPT
    url: https://receiver.example
    password: ${RECEIVER_TOKEN}
    mappings:
      sales: orders
    connectorOptions:
      receiptNamespace: sales-events
```

## Acceptance fixture

Run from the repository root with Docker and Java 21. Add the path to Chrome to exercise the saved connection, task wizard and logo fallback in the browser.

```sh
python3 tests/message-connector-external.py \
  --java /path/to/java21/bin/java \
  --core /path/to/frozen-core.jar \
  --plugin connectors/products/messaging/http-receipt/target/rivomesh-http-receipt-provider-0.1.0-SNAPSHOT.jar \
  --output target/http-receipt-acceptance \
  --chrome "/path/to/Chrome"
```

The fixture uses a fresh disposable MySQL database and HTTP receiver. It checks a lost confirmation, stable event identity on retry and recovery from the saved checkpoint.

## Files for another provider

- Module `pom.xml` with the public connector API on the provided classpath and any provider-owned SDK dependencies.
- Provider and publisher classes with a unique product ID, profile, field definitions and resource identity.
- `META-INF/services/io.github.rivomesh.api.ConnectorProvider`.
- A provider-owned PNG under `META-INF/rivomesh/`, with provenance or attribution, plus a V1 configuration example.
- Optional `META-INF/rivomesh/product-details/<PRODUCT_ID>.json` in the Provider JAR. The console can display `name`, `category`, `website`, `description`, `descriptionZh`, `commercialSupport`, `commercialSupportZh` and `supportWebsite`. Use HTTPS for links. Connector capabilities includes registered roles even when the file is absent.
- Contract and deployment fixtures covering probes, confirmed sends, uncertain acknowledgments, restart and absence of the module.

The receipt icon in this example was created for this repository.
