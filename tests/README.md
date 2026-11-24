# Rivomesh test entry points

Run commands from the repository root with Eclipse Temurin 21 LTS. Fixture commands use disposable services and write diagnostics under `target/`.

| Scope | Entry point |
| --- | --- |
| Java unit and module tests | [Maven verify command](../CONTRIBUTING.md) |
| Browser console DOM tests | `npm --prefix tests/ui ci`, then `npm --prefix tests/ui test` |
| Chromium viewport, dialog and reduced-motion checks | `node tests/ui/browser-layout.mjs "/path/to/chromium"` from the repository root |
| SDD and documentation checks | `python3 tests/sdd-check.py` |
| Release JAR structure and provider checks | `python3 tests/verify-artifact.py` after packaging |
| PostgreSQL and Oracle source profiles | [PostgreSQL fixture](postgres-source-run.py) · [Oracle fixture](oracle-source-probe.py) |
| Ratis quorum loss, CDC Worker recovery and native SQL handoff | [MySQL and PostgreSQL fixture](ratis-worker-recovery.py) · `python3 tests/ratis-worker-recovery.py` with `--handoff` for an expired writer transfer or `--routed` for shared task ownership, conflicting destinations, durable commands and restart ordering |
| Task archive, original checkpoint resume and deletion through Ratis | `python3 tests/ratis-worker-recovery.py --task-lifecycle --artifact <jar> --runtime-memory 2g --runtime-processors 2 --controller-heap 256 --worker-heap 192` |
| Cross-node control and recovery | [Global control fixture](global-control-pipeline.py) · [Recovery profiles](../docs/en/capture-recovery.md) |
| Messaging and SQL target profiles | [Compatibility matrix](../docs/en/compatibility.md) · [Native verification archive](../docs/verification/README.md) |

Test assets are grouped by service when they are shared across fixtures. Examples include [Hive settings](hive/), [Kafka fixtures](kafka/) and [Oracle fixtures](oracle/). Connector-level Java tests are beside their module sources under [connectors](../connectors/). For new source and destination changes, use shared contract tests and add a native profile for the affected engine boundary. [Repository layout](../docs/en/repository-layout.md)


## First-release connector qualification

- SQL Server 2017, 2019, 2022 and 2025 use [the same native runner](sqlserver-native-run.py). Run it separately for each release on Linux x86-64 with the corresponding image, JDK 21 and the Microsoft JDBC driver. Provide `ACCEPT_EULA=Y` after reviewing the image terms. Pass the packaged JAR, JDBC JAR and an unused output directory. Use `--dev-container rivomesh-dev-rivomesh-1` to execute inside the persistent development container. Use `--emulated` to reproduce the accepted local Docker `linux/amd64` functional profile on an ARM64 host. The manifest records the host and Docker daemon architectures. The runner records the exact engine build, captures the original LSN, checks a Worker restart, repairs a target SQL failure and checks cleanup-gap refusal. Add `--scoped-logins --postgres-fanout` and preload `postgres:17.12` to verify distinct restricted SQL Server accounts and an independent PostgreSQL subscription through target outages and rollback.
- [Oracle source qualification](oracle-source-probe.py) accepts the version family, image and service names. Use `--logminer --pipeline` to run snapshot, archive capture and original-SCN restart. An XE installation typically uses `--expected-version 21 --root-service XE --pdb XEPDB1`. Use the installed service and PDB names for Oracle 19c.
- [Oracle target qualification](oracle-target-run.py) uses disposable MySQL and Oracle PDB containers. Pass the packaged JAR and external Oracle JDBC driver. Specify `--image`, `--oracle-platform` and `--pdb` for a different Oracle family. The default uses Oracle Free and FREEPDB1.
- [GBase 8a publication qualification](../deploy/development/verify-gbase8a.sh) executes the deployed writer in `model` or `native` mode. The model launches disposable PostgreSQL and force-stops it before replay. The original Docker volume and JDBC journal are reused for recovery. For native mode, install the 8a JDBC JAR on the development container and pass `RIVO_GBASE8A_URL`, `RIVO_GBASE8A_USER` and `RIVO_GBASE8A_PASSWORD` for an isolated vendor cluster. The native fixture uses generated test namespaces that can be retained for inspection.
