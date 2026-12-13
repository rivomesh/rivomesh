# CSV file snapshot Provider

The standalone Provider adds product CSV and profile `CSV_UTF8_V1`. The console obtains the product name and PNG logo from the Provider JAR. A saved connection uses `csv://local/<dataset>`. Set `RIVOMESH_CSV_ROOT` on the execution node to an operator-owned mounted directory and create the dataset under it. The default root is `data/csv`. The source account needs read access. The destination account needs write access and a filesystem that supports hard links and directory sync.

## Build and load

Build the optional CSV JAR from the repository root with Java 21 and the matching connector API. The Maven coordinate is `io.github.rivomesh.example:rivomesh-csv-file-provider`.

    mvn -B -s build/settings.xml -pl :rivomesh-connector-api -am -DskipTests install
    mvn -B -s build/settings.xml -f connectors/products/lakehouse/csv/pom.xml verify

Keep the CSV JAR on the Controller, Agent and Worker classpaths wherever CSV tasks are admitted or executed. For CLI preflight, place it on the same classpath as the application.

    java -cp rivomesh-app.jar:rivomesh-csv-file-provider-0.1.0-SNAPSHOT.jar io.github.rivomesh.Main check task.yaml

## Source and destination settings

In a V1 SQL-to-CSV task, select CSV as the target product. Supply the destination connection URL and map one source schema to the filename prefix. The task uses full snapshots.

    targets:
      - id: target-1
        product: CSV
        connectorKind: FILE_SNAPSHOT
        url: csv://local/exports
        mappings:
          public: export
        syncMode: SNAPSHOT_ONLY

To import files, select one or more file stems in namespace csv. Supply a PostgreSQL target and map csv to the destination schema. Use `SNAPSHOT_ONLY` on that target.

    source:
      clusterId: csv-import
      type: CSV
      connectorKind: FILE_SNAPSHOT
      topology: SINGLE
      jdbc:
        url: csv://local/imports
    databases: [csv]
    sourceTables:
      csv: [orders]

The first header column supplies the key. Each key must be unique, nonempty and at most 2,048 UTF-8 bytes. All imported columns are text. Headers have up to 256 distinct lowercase identifiers. Dataset and file stems begin with a lowercase ASCII letter and can contain lowercase letters, digits and underscores. A file can contain up to 250,000 data rows and 32 MiB. An individual record can use up to 128 KiB. Quoted values may contain delimiters, quotes and newlines. The unquoted marker \N is SQL NULL. Quoted "\N" and quoted "" retain their original string values. The SQL workspace can preview the contents of one file at a time.

An exported table uses a single primary key. The file begins with that key's column, followed by the other columns in source order. Column values use the source's text wire representation. The published name is `<prefix>__<table>.csv`. The file stem fits PostgreSQL’s 63-byte identifier limit. Outputs become visible only as complete files. Name conflicts are rejected. A retry verifies the staged digest and file identity before advancing the original snapshot receipt. Keep each destination's hidden `.rivo_csv_<prefix>` directory with the dataset to retain identity, per-part receipts and publication proofs. Tasks can use a local journal or a separately configured PostgreSQL journal connection.

### Shared read-only workspace preview

A saved connection can opt in to automatic executor selection with an explicit dataset identity and a preferred node.

```text
csv://local/reports?datasetId=22dc7f8a-668d-4aaa-9795-2cd12741304a&preferredNode=node-a
```

Use a unique UUID for each shared dataset. Provision `.rivomesh-dataset-id` in the dataset directory on the shared filesystem with the UUID as its only line. Each executor uses its own configured CSV root to mount that same dataset directory. Keep the marker on the shared filesystem and assign a new identity to independent copies.

The connection revision preserves the preferred executor. When it is unavailable, a routed read-only preview can use another healthy executor authorized for the current user, after the provider checks the same dataset ID. The response identifies the executor that returned the rows. Plain `csv://local/<dataset>` endpoints continue to use explicit executor selection. File writes use the synchronization task owner and its existing publication receipts.
