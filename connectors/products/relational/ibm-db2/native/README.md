# Db2 LUW incremental log reader

DB2_READ_LOG_V1 is explicit and simulation-tested only. The normal connector continues to use the transactional outbox. The SDK runs in an optional local container or a host-installed launcher. The main application image contains no IBM SDK binaries. Do not enable this route on production data before live qualification.

Use a dedicated little-endian LUW 11.5.9 instance with a single primary-key table using DATA CAPTURE CHANGES and non-null, uncompressed inline SMALLINT, INTEGER or BIGINT columns in physical order. Use simple upper-case names. Preserve the logs needed by the oldest pending transaction. Start a new incremental-only task while writers are quiesced until its first baseline is durable. An existing outbox cursor cannot be reused.

## Optional Docker SDK service

Use only with a locally licensed IBM Db2 Community 11.5.9.0 image on a host that can run linux/amd64. The overlay uses the image as a client build environment and does not start a database server. Keep the derived image private. The regular development refresh omits this service.

After accepting the IBM license for your intended use, set `RIVOMESH_DB2_LICENSE=accept` in the invoking environment. With a packaged JAR, run the following from the repository root.

```sh
RIVOMESH_DB2_SDK=1 bash deploy/development/refresh.sh --artifact
```

For standalone Compose add `-f deploy/db2-sdk.yml` after `-f deploy/docker-compose.yml` and run `up -d --build --wait` with the usual platform token. The SDK build compiles sdk_reader.c, creates a client instance and starts a non-root process. The worker uses a shared Unix socket on a private named volume. No incoming port is published. Allow outbound connections from the SDK container to the same Db2 endpoint as the Java worker. The requested endpoint, username and password come from the task. Only host, database, port and TLS options are written to a temporary CLI configuration. A TLS endpoint requires the IBM CLI trust store to trust the server certificate independently of the Java trust store. Use an explicit port for non-default endpoints.

Select DB2_READ_LOG_V1 for an incremental-only task. The SDK checks the client at startup. A HEAD request checks login, server version, DATA CAPTURE CHANGES and log access. A healthy service alone does not verify the source database. The SDK uses the restore/reuse markers in the log response as an incarnation check. Revalidate source identity after restore. A scope-specific launcher takes precedence over the socket. To disable the SDK, stop its incremental tasks, remove the overlay and recreate the worker, then stop and remove the db2-sdk service. Do not reuse its checkpoints with a different reader.

For an isolated smoke test with the license variable set, run `bash tests/fixtures/workspace/db2_sdk_smoke.sh /path/to/rivomesh.jar`. It tests an expected connection refusal in an isolated network. The script removes only the temporary Compose project and its volume. Local simulation uses `python3 tests/fixtures/workspace/db2_continuous.py /path/to/rivomesh.jar`.

## Alternative host installation for isolated validation

The host launcher needs a local catalog alias.

With the Db2 development environment loaded and an isolated database selected for package binding, precompile db2reader.sqc and link db2reader.c against the instance's SDK. Example commands for an instance owner in the reader source directory follow.

```sh
db2 connect to FIXTURE
db2 prep db2reader.sqc
gcc -std=gnu11 -I"$HOME/sqllib/include" -L"$HOME/sqllib/lib64" db2reader.c -ldb2 -o db2reader
db2 connect reset
```

Install a trusted executable launcher outside task-controlled storage. Give the worker the required SDK environment and local Db2 permissions. Use a fixed alias, schema, table and unique log incarnation. Rotate the incarnation on restore, log chain replacement or reseed. The launcher must refer to the same database and table as the JDBC login. Its only input from the worker is HEAD or an unsigned LRI pair.

```sh
#!/bin/sh
exec /opt/rivomesh/db2reader FIXTURE APP EVENTS fixture-chain-01 "$1"
```

Set the worker JVM property `-Drivomesh.db2.<scope>.reader=/absolute/path/to/launcher`. The scope is the lowercase SHA-256 of the compact UTF-8 JSON array of cluster ID, exact JDBC URL, login name, database, schema and table. For example, run the following with the actual non-secret connection fields.

```sh
python3 - <<'PY'
import hashlib, json
scope = ['lab', 'jdbc:db2://localhost:50000/FIXTURE', 'reader', 'FIXTURE', 'APP', 'EVENTS']
print(hashlib.sha256(json.dumps(scope, ensure_ascii=False, separators=(',', ':')).encode()).hexdigest())
PY
```

Each poll reads at most one SDK buffer. The reader rejects incompatible records, mismatched table identifiers, gaps and regressing frontiers. A missing launcher fails with DB2_SDK_READER_REQUIRED. Stop the task on a retention gap and establish a new consistent baseline. Never move a checkpoint forward manually. The local release check must also confirm archive-only replay after a database restart and verify physical source identity against the configured launcher.
