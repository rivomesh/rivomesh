# Rivomesh test entry points

Run commands from the repository root with Eclipse Temurin 21 LTS. Fixture commands use disposable services and write diagnostics under `target/`.

| Scope | Entry point |
| --- | --- |
| Java unit and module tests | [Maven verify command](../CONTRIBUTING.md) |
| Browser console DOM tests | `npm --prefix tests/ui ci`, then `npm --prefix tests/ui test` |
| SDD and documentation checks | `python3 tests/sdd-check.py` |
| Release JAR structure and provider checks | `python3 tests/verify-artifact.py` after packaging |
| PostgreSQL and Oracle source profiles | [PostgreSQL fixture](postgres-source-run.py) · [Oracle fixture](oracle-source-probe.py) |
| Cross-node control and recovery | [Global control fixture](global-control-pipeline.py) · [Recovery profiles](../docs/en/capture-recovery.md) |
| Messaging and SQL target profiles | [Compatibility matrix](../docs/en/compatibility.md) · [Native verification archive](../docs/verification/README.md) |

Test assets are grouped by service when they are shared across fixtures. Examples include [Hive settings](hive/), [Kafka fixtures](kafka/) and [Oracle fixtures](oracle/). Connector-level Java tests are beside their module sources under [connectors](../connectors/). For new source and destination changes, use shared contract tests and add a native profile for the affected engine boundary. [Repository layout](../docs/en/repository-layout.md)
