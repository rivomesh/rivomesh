# Contributing to Rivomesh

Start with the [repository layout and adapter contracts](docs/en/repository-layout.md). The [local development guide](docs/en/local-development.md) covers IDE startup, foreground tasks and logs. The [test guide](tests/README.md) lists the verification commands.

Rivomesh uses the Apache License 2.0 for its project source. When including third-party material, record its origin and retain its applicable license and attribution notices. [Project license](LICENSE) · [NOTICE](NOTICE)

Use the [SDD requirement list](docs/sdd/001-control-recovery-compatibility/requirements.json) to identify the scope of a change. Keep the English and Chinese specifications, task list and acceptance records aligned when behavior changes.

Build and verify with Eclipse Temurin 21 LTS. Check `mvn -version` before packaging. The [current status](docs/en/implementation-status.md) lists the tested JDK, source, target and deployment profiles.

```sh
test_tmp="$(pwd -P)/target/test-tmp"
mkdir -p "$test_tmp"
JAVA_TOOL_OPTIONS="-Djava.io.tmpdir=\"$test_tmp\"" mvn -B -s build/settings.xml verify
python3 tests/sdd-check.py
npm --prefix tests/ui ci
npm --prefix tests/ui test
```

The recovery evidence tests use a physical temporary path. Setting it at JVM startup covers both Maven and forked test JVMs.

Use disposable databases for recovery tests. Include the pinned versions, artifact hash, commands and results in the change description. Upload concise diagnostics with authentication material and business rows removed.

Run the [candidate functionality gate](docs/en/release-inventory.md#candidate-functionality-gate) and record the [distribution review](docs/en/release-inventory.md#asf-distribution-review) for the same candidate.

See the [release inventory guide](docs/en/release-inventory.md) for the SBOM, embedded dependency markers and the distribution review still required. See the [Chinese project and acceptance notes](docs/zh-CN/requirements-and-decisions.md) for the same SDD workflow.
