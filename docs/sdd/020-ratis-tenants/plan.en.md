# RM-SDD-020 · Ratis tenants and sign-in

CT-01–03 Compare account directories and keep independent backups. Claim only fresh directories. Never silently merge credentials or replace a bound policy.

CT-04–07 Check directory revisions and node policies. Commit ownership, resource and audit together. Gate menus on peer, revocation and isolation tests. Close items after candidate rehearsal.

## Standalone baseline

Run the same grants as platform admin, tenant admin, scoped member and denied member. Sign in on A, write on B and read on C. Repeat after a restart, failover and revocation. Check outcomes and audit events. A menu or read-only summary cannot establish parity.

| Area | Standalone checks | Additional cluster checks |
|---|---|---|
| Identity | Tokens, passwords, organization sign-in, role changes, tenant switching and logout | Shared sessions and revocations, mixed directory rejection |
| Connections and files | Create, edit, test, rotate, archive, version, download and use | Ownership, quotas and concurrent writes |
| Tasks | Wizard, import, details, lifecycle, metrics, validation, DDL, revisions and recovery | Placement, handoff, failover and deduplication |
| Workspace | Catalog, query, submit, approve, execute, cancel and history | Route to the executor without duplicate execution |
| Audit and notifications | Search, export, original SQL and read receipts | Recheck tenant grants at the origin |
| Operations | Settings, capabilities, guide and node status | Quorum, elections, node operations and failover |

CT-09 requires a fixed callback origin and explicit deployment opt-in for HTTP. Never infer the callback from request headers.

## Deployment and browser entry

- CT-10 Render Helm templates, issue a peer certificate for each namespace, release, ordinal and internal DNS suffix and check both TLS purposes. Keep private keys local and refuse overwrites.
- CT-11 Separate the listener, Service, NodePort and browser address. Check Nginx prefix removal, preserved prefixes, pages, sessions and organization login. Keep the external URL independent of Raft peer addresses.

## Reproduce the tenant recovery test

Run from the repository root with a local Docker daemon, PostgreSQL image `postgres:17.12`, Node.js and Chrome. Set `RIVOMESH_CHROME` to the executable path to include browser checks. Without this variable the test covers the API and worker only.

```sh
RIVOMESH_CHROME="/Applications/Google Chrome.app/Contents/MacOS/Google Chrome" \
  sh tests/tenant-postgres-recovery.sh -pl :rivomesh-app -am
```

The test uses a disposable database and three local peers. It verifies a stopped-period update, the original slot and generation, and one target receipt increment after approval of TRUNCATE plus INSERT. The browser proxy switches upstream peers without changing the public URL. After B shuts down gracefully, the browser reloads via C and checks the session on A. Abrupt leader loss requires a separate test.

## Standalone comparison and abrupt leader loss

Use JDK 23, Node.js 22, Python 3 and Chrome. Run from the repository root. The script creates temporary controllers, users and ports. It stops only its own elected JVM with SIGKILL. The browser keeps a single loopback origin. The fixture deletes the temporary directories after the test.

```sh
./build/maven -s build/settings.xml -pl :rivomesh-app -am -DskipTests package
RIVOMESH_CHROME="/Applications/Google Chrome.app/Contents/MacOS/Google Chrome" \
  node tests/ui/browser-ratis-election.mjs runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar
```

The comparison covers tenant administrators, viewers, task operators, data developers, change approvers, auditors, file downloaders, file managers, file users, members without grants and a custom task reader. The cluster creates a stopped task through one surviving peer and reads and changes it via the other. The recovery check expects HTTP 409 with `SOURCE_REVIEW_REQUIRES_CAPTURE_ERROR` before the first worker starts. The separate PostgreSQL test exercises a real approval and replay.

### Cross-peer changes and recovery

- Read connection references from the second entry, preview and commit a rebind at the current revision. Only references travel in the command. The owner resolves credentials. Wait for the final receipt and read the revision again. Reject readers and foreign connections.
- Append one authorized target without changing existing pins. Review stopped state and the journal cut on the owner. An uninitialized journal must yield no approval. A forged digest must leave the revision unchanged. The successful path requires an external journal and a message destination supporting owner-side addition. Run `TenantPostgresRecoveryTest.sharedTenantAppendsRedis` in isolation to verify lease expiry after stop, cross-peer submission and preservation of the original receipt.
- Submit a GaussDB DDL approval at the pre-rebind revision and check the conflict and unchanged task revision. Live approval also requires transaction digest, subscription row stream, next transaction boundary, destination schema and resume position checks. PostgreSQL truncate replay covers the shared approval path only.
- Run `python3 tests/gauss/cluster-ddl-model.py` from the repository root with local Docker and a cached PostgreSQL 17.12 image. A private JVM uses a read-only test driver to model the centralized B slot, three Ratis peers, a real journal and disposable PostgreSQL. Check for `CT08_DDL_OK`. Distributed CN, live connectivity and slot acknowledgment require separate verification.

### CT-08 live distributed GaussDB verification

Run `GaussCnTenantAcceptanceTest.realCoordinator` only on a disposable distributed 505.2.1.SPC0800 database and a fresh dedicated CSN slot. Both names must start with `ct08_`. Prepare `ct08.orders(id bigint primary key)` with REPLICA IDENTITY FULL and only id 17. Pause other writers. The test advances the slot, adds tenant_no and inserts id 18. It removes its temporary controllers, journal and PostgreSQL target. The fixture owner handles source cleanup separately. Never point the test at business resources.

Use a private mode 0600 JSON file outside the repository with endpoint (single CN JDBC URL), database, username, password, slot, startCsn (decimal string) and replicationPort (number). The account needs replication, primary DN slot observation and table alteration and insert privileges. With local Docker, a cached postgres:17.12 image and JDK 21+, run the command in [the live test instructions](plan.md#ct-08-分布式-gaussdb-实库验收). Require a non-skipped live test, matching baseline and rows, cross-peer review and duplicate approval, resumed replication with B offline and matching durable and confirmed CSNs after shutdown. A remains the task owner.

Set `RIVOMESH_ROLE_TEST_ROUNDS=12` on the browser election test to repeat policy writes and revocation checks across the three peers.
