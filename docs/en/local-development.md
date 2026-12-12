# Local development and logs

[中文](../zh-CN/local-development.md) · [Deployment guide](console-and-deployment.md) · [Version compatibility](compatibility.md)

## Docker development verification

Run `deploy/development/refresh.sh` to build from the current workspace and refresh the persistent `rivomesh-dev-rivomesh-1` container. Open http://127.0.0.1:8080 and use the access token in `deploy/development/.env`. Refreshes preserve the Compose data volume and existing token. The script verifies readiness, login, browser session and the adapter catalog and writes the deployed image and JAR identity to `target/rivomesh-dev/smoke.json`. Startup or smoke failures restore the previous image.

Put external JDBC JARs in `deploy/development/drivers/` and refresh to load them in the controller and its Workers. Qualify new features against this deployed artifact with isolated database fixtures. Record the engine versions, results and deployed JAR checksum. Connect native x86-64 or vendor environments as required while retaining the same RivoMesh artifact. [Refresh script](../../deploy/development/refresh.sh)

For an artifact already built with JDK 21, deploy it directly with `deploy/development/refresh.sh --artifact`.

Refresh captures the receipts of existing tasks and checks that they remain readable and monotonic for the same task revision. It also checks that previously running tasks resume. A failed checkpoint check restores the previous image.

For standalone development, set `publicOrigin: http://rivomesh.test:8080` and `secureCookie: false` under `sessions` in `deploy/development/platform.yml`, or publish the same settings in **System settings → Node runtime**. Resolve the development name to loopback and keep the Compose port bound to loopback. After restarting, open the console on that name and register `http://rivomesh.test:8080/auth/oidc/callback` with the identity provider.

To expose the console below a path with Nginx, set the public address to `http://rivomesh.test:8080/rivo` and register `http://rivomesh.test:8080/rivo/auth/oidc/callback`. The following proxy preserves the `/rivo/` prefix.

```nginx
location = /rivo {
    return 308 /rivo/;
}
location /rivo/ {
    proxy_pass http://127.0.0.1:8080;
    proxy_set_header Host $http_host;
}
```

## Start the console from source

Run these commands from the repository root. Maven and the application use Eclipse Temurin 21 LTS. The application JAR includes the console HTML, CSS and JavaScript. Node.js is used for console tests.

```sh
java -version
mvn -version
./build/maven -B -s build/settings.xml -pl :rivomesh-app -am -DskipTests package

app="$(python3 build/runtime_artifact.py)"
export RIVOMESH_TOKEN="$(openssl rand -hex 32)"
java -Xmx512m -jar "$app" serve config/platform.yml
```

Open http://127.0.0.1:8080 and sign in with the generated token. The console and health endpoint can start without database connections. If the port is in use, change `port` in the local platform configuration and restart. The default task directory is `config/tasks/` and the platform state is in `data/platform/`. Relative paths resolve against the configuration file's directory. [Login and sessions](browser-sessions.md)

When creating a task, select the matching source version and target profile, then enter connections, credentials and database mappings. You can also import the [MySQL multi-database example](../../config/pipeline-v1.yml) and keep the databases and targets available to your local process. Set the environment references that the edited file still uses, such as `MYSQL_PASSWORD`, `POSTGRES_PASSWORD`, `GAUSS_PASSWORD` and `RIVOMESH_NODE_ID`. Run the connection and object check first. Startup then validates write privileges and the target's current state.

In an IDE, import the Maven reactor from the root `pom.xml`. Use `io.github.rivomesh.Main` in the `runtime` module, the repository root as the working directory, and `serve config/platform.yml` as program arguments. For breakpoints in capture and apply code, run the foreground task below. The console starts each managed task in a separate Worker JVM. Repackage and restart after changing application code or console resources.

## Run one task in the foreground

Use a task configuration with the actual connections, mappings and a separate journal path. The commands below assume `config/dev-pipeline.yml`. Use a separate pipeline identity, journal and destination namespaces, or stop the matching managed task before running it directly.

```sh
task="$PWD/config/dev-pipeline.yml"
java -jar "$app" check "$task"
java -jar "$app" run "$task"
```

`run` stays in the foreground. Press Ctrl+C to shut down. In a second terminal with the same JAR, configuration and required environment variables, run `java -jar "$app" status "$task"` to read the initialized journal's source coordinate, subscription receipts and error generations. Use `check` before the first run. Keep the original identity, journal and destination receipts to resume from the existing checkpoint. [commands and recovery](pipeline.md)

An Oracle source or GBase 8s target requires its own JDBC JAR. Run `java -cp "$app:/path/to/driver.jar" io.github.rivomesh.Main check "$task"` and use the same classpath for `run` or `serve`. An external-vendor build also needs the drivers excluded from the JAR and required by that task, such as MySQL Connector/J. [External driver build and entry point](release-inventory.md#candidate-with-external-vendor-jdbc-drivers)

## Read and configure logs

| Process | Output |
|---|---|
| Foreground `serve` or `agent` | Controller or Agent stdout and stderr, including the listening address. |
| Foreground `run` | Task stdout and stderr in the terminal. |
| Console-managed Worker | Merged stdout and stderr at `dataDirectory/logs/<task-id>.log`. Rotation keeps `<task-id>.log.1` as the previous segment. Each segment is capped at approximately 8 MiB. |
| Console diagnostics | The task view shows capture and target phase events, retries and pauses. File access on the execution node provides the raw output. |

With the local defaults, follow recent output using `tail -n 100 data/platform/logs/<task-id>.log` and inspect `.log.1` for context before a rotation. The terminal, Compose and Kubernetes process logs contain Controller or Agent output. Read managed Worker files on the node that executes the task.

In Bash or Zsh, use the following command to show output and keep a private copy. Put JVM `-D` options before `-jar`. These options configure SLF4J Simple. Direct `run` diagnostics keep their original format.

```sh
set -o pipefail
umask 077
mkdir -p target/dev-logs
java -Dorg.slf4j.simpleLogger.defaultLogLevel=debug \
  -Dorg.slf4j.simpleLogger.showDateTime=true \
  -Dorg.slf4j.simpleLogger.dateTimeFormat="yyyy-MM-dd HH:mm:ss.SSS" \
  -jar "$app" run "$task" 2>&1 | tee -a target/dev-logs/worker.log
```

For libraries that use JUL, pass `-Djava.util.logging.config.file=...`. The repository's [logging.properties](../../tests/logging.properties) is a test example that prints WARNING and higher. A managed Worker has its own heap setting and receives neither the parent JVM's `-D` flags nor its `JAVA_TOOL_OPTIONS` by default. Use the foreground entry point to debug Worker library output.

For `PIPELINE_DIAGNOSTIC`, start with the capture phase and error code. For `TARGET_RETRYING` or `TARGET_PAUSED`, use the target ID to correlate the connection, SQLState and vendor error. For `JOURNAL_BACKPRESSURE`, check the journal limit, free disk space and subscription backlog. Use the status command or console to check capture and delivery coordinates. Remove credentials, SQL values and business rows before sharing diagnostics.

## Docker Desktop storage

When a container reports `No space left on device`, check the free space at its data path. The Docker Desktop virtual disk can be full while the host still has free space. The cleanup command below selects RivoMesh build steps and removes reclaimable build cache older than 24 hours.

```sh
docker exec rivomesh-dev-rivomesh-1 df -h /app/data
docker system df
docker buildx du --filter 'description~=rivomesh[.]jar|runtime/target/|build/settings[.]xml'
docker buildx prune --force --filter 'until=24h' \
  --filter 'description~=rivomesh[.]jar|runtime/target/|build/settings[.]xml'
```

After freeing space, allow the existing development service and databases to recover. Retry fixtures that failed during initialization one at a time. Keep their earlier failure reports.

## Local checks

```sh
./build/maven -B -s build/settings.xml -pl :rivomesh-app -am test
python3 tests/sdd-check.py
npm --prefix tests/ui ci
npm --prefix tests/ui test
```

The startup build skips tests. See the [contribution guide](../../CONTRIBUTING.md) and [test guide](../../tests/README.md) for full verification, the physical temporary directory, native database fixtures and browser tests.
