# Connection workspace and operations tasks

[Rollout order](plan.en.md) · [Acceptance](acceptance.en.md)

- [x] T-CW-01 · Standalone, two-node and multi-node deployment · P0 · DONE
- [x] T-CW-02 · Task details, failure timeline and credential editing · P0 · DONE
- [x] T-CW-03 · Configurable persistent sign-in · P0 · DONE
- [x] T-CW-04 · Connection workspace and connector capabilities · P0 · DONE
- [x] T-CW-05 · Data-flow connection references and existing-task migration · P0 · DONE · depends on CW-04
- [x] T-CW-06 · Independent structure browser and data preview · P1 · DONE · depends on CW-04
- [x] T-CW-07 · Synchronization previews and permission checks · P0 · DONE · depends on CW-05, CW-06
- [x] T-CW-08 · Live metrics, historical aggregation and retention · P1 · DONE · depends on CW-04, CW-05
- [x] T-CW-09 · Console design, guidance and operation coverage · P1 · DONE · depends on CW-02, CW-08
- [x] T-CW-10 · Bounded SQL query workspace · P2 · DONE · depends on CW-06
- [x] T-CW-11 · Oracle ADB Free qualification profile · P2 · DONE

## First-stage deliverables

- [x] CW-02 · Combine creation, connection checks, control receipts and capture events. Keep supervisor restarts, exit codes and known authentication failures.
- [x] CW-02 · Rotate an Oracle root password against a real database, retain the independent PDB credential and resume from the saved SCN.
- [x] CW-03 · Preserve remembered standalone sessions across restart, persist logout revocation and count activity independently from polling.
- [x] CW-03 · Configure session limits and administrative revocation in the console. Verify browser reopening and same-origin entry failover.

## Connection products and roles

- [x] CW-04 · Group the source and destination capabilities under one product entry each for MySQL, PostgreSQL, SQL Server and Oracle. Allow either role or both. Show, save and validate the fields and credential references for enabled roles.
- [x] CW-04 · Give openGauss and distributed GaussDB separate product IDs, icons, configuration profiles, native identity checks and capability statuses. Qualify distributed writes independently.
- [x] CW-04 · Test each saved role credential from its connection card. Show role, executor, revision and time. Label distributed GaussDB as an engine identity check.
- [x] CW-04 · Choose an active Ratis executor for the saved role and revision. Verify authorization, executor availability and credential redaction.
- [x] CW-04 · Qualify standalone and Ratis connection status grants, revocation, audit and redaction. Verify role, form and mark for 23 catalog products.
- [x] CW-05 · Filter wizard connections by product and enabled role. Preview and save same-product, same-resource bindings for stopped tasks. Preserve untouched references and synchronization identity.
- [x] CW-05 · Bind two existing Docker tasks to independent source and destination connections. Verify restart, checkpoint and snapshot receipts for the running flow and unchanged state for the stopped flow.
- [x] CW-05 · Bind a legacy `GAUSS` target to `OPENGAUSS` at the identical named JDBC database. Verify engine and revision during preview and save.
- [x] CW-05 · Qualify openGauss console binding, controller and Worker restart, slot and receipt continuity, snapshot and relation OIDs on native databases.
- [x] CW-05 · Bind and rotate both PostgreSQL logins of one task across Ratis entry points. Verify its original position and receipts after restart on native databases.
- [x] CW-05 · Preview and apply one connection's credential revision to selected runs. Verify two selected tasks, an unselected peer and reopen in standalone, with ambiguous Ratis receipts covered in the UI fixture.
- [x] CW-05 · Resume a native Ratis batch after one task owner goes offline. Verify the peer task applies independently and the returning owner completes the original receipt.
- [x] CW-05 · Export a bound task as V1 and import it under a new ID with receiver credentials. Verify destination mapping and credential redaction.
- [x] CW-07 · Run read-only source and destination checks separately on connection cards and distinguish observed, unconfirmed and unattempted checks.
- [x] CW-07 · Show source tables, planned destination types and message structure in the creation wizard and check history. Reuse the runtime type and routing rules.
- [x] CW-07 · Inspect selected PostgreSQL source column grants and destination schema, business table and receipt privileges. Verify missing grants, row security and absence of side effects on a native database.
- [x] CW-07 · Verify MySQL 8.4.13 read and write plans for selected tables and existing InnoDB destinations. Check missing grants, unchanged rows and GTID, and absence of a newly created receipt database.
- [x] CW-07 · Inspect openGauss 7.0.0-RC3 PG-mode grants for management schema, receipts, ownership and routed relations. Report A-mode grants as unconfirmed.
- [x] CW-07 · Native openGauss 7.0.0-RC3 PG and A modes verify column grants, snapshot-only scope and receipt row locking.
- [x] CW-07 · Inspect selected source column and destination DML grants on native SQL Server 2025. Verify missing grants, a single-column UPDATE revocation and row security.
- [x] CW-07 · Verify Oracle Free 23.26.4.0.0 PDB read and FLASHBACK grants, routed destination column privileges, VPD and non-binary name comparison.
- [x] CW-07 · Verify scoped source reads, capture preflight and destination grants. Accept openGauss natively and verify distribution keys, indexes, grants and receipt recovery boundaries for distributed GaussDB with the Huawei documentation model.
- [x] CW-08 · Wire scheduled local flow, subscription and node sampling and bounded historical queries.
- [x] CW-08 · Read task and subscription history from the current owner through another Ratis console. Verify viewer scope, journal generation changes, missing series and collector labels.
- [x] CW-08 · Read a selected online node’s local history through another Ratis entry, including a voting-only member. Verify offline status, authorization and sample scope.
- [x] CW-08 · Retain eight recent Ratis assignments and partition backlog by assignment and journal generation. Label current assignment, unbound history and node-local delivery duration.
- [x] CW-08 · Select an earlier task assignment from an authorized console. Verify collector directory and journal generation and expose a gap when the collector is unavailable.
- [x] CW-08 · Verify two real managed failovers on MySQL 8.4.13 → PostgreSQL 17.12, separate new-owner samples, an offline predecessor gap and the original task and subscription samples after restart.
- [x] CW-10 · Wire PostgreSQL 17 dedicated query accounts, encrypted profiles, TLS, redaction, cancellation and durable audit into the console. Verify provisioning and revocation on a native database.
- [x] CW-10 · Grant read-only access to one query profile. Verify default denial, redaction, viewer-role audit, revocation and separation from connection administration on a native database.
- [x] CW-10 · Trigger a bounded query timeout with a native PostgreSQL table lock and confirm recovery after release. Document separate approval profiles for writes and DDL.
- [x] CW-06 · Add independent browsing and bounded previews for the OceanBase MySQL profile. Verify tenant mode, privileges and safe columns with JVM tests.
- [x] CW-06 · Browse a direct Redis database with Redis 8.0.2. Verify readable stream keys, write-only access refusal, pagination and redacted errors.
- [x] CW-06 · Browse credential-free Kafka topics using the saved destination role on Kafka 3.9.0. Verify broker ACLs, pagination and unchanged topic and consumer state.
- [x] CW-06 · Browse an authorized PostgreSQL 17.12 catalog through a different entry in a three-member Ratis cluster. Verify role, revision, pagination, executor and bounded local row preview.
- [x] CW-06 · Verify MySQL 8.4.13 catalog visibility without a default database. Verify Oracle Free 23.26.4.0.0 root and PDB scope, column pagination, preview and access refusal.
- [x] CW-09 · Verify the 320 px layout, persistent dialog actions in both languages, keyboard access to task and connection metrics, and focus recovery after rerendering in Chrome.
- [x] CW-09 · Review Accounts, sessions, OIDC, audit and configuration history. Localize the close actions. Verify fixed headings in Chrome at three viewport widths and document operation entry points.
- [x] CW-09 · List authorized Ratis assignments from the task workspace. Verify remote task and subscription history, an unavailable previous executor, and keyboard focus for a Viewer in Chrome.
- [x] CW-09 · Open an authorized Ratis task by exact ID as a Viewer. Verify keyboard submission, focus, late response handling and removal of the snapshot after access is revoked.
- [x] CW-09 · Review a move between PostgreSQL databases from the task editor. Chrome covers bilingual layout, masked addresses and long table names. Native databases verify owner execution and the saved revision.
- [x] CW-09 · Show fixed Kafka topic observations, the journal cut and partition offsets. Verify bilingual review and a blocked result while leaving configuration save disabled.
- [x] CW-09 · Operations guide exposes task, access, recovery, deployment, migration and audit entry points. Packaged console verifies 34 bilingual manuals. Chrome verifies keyboard focus, light and dark themes, and three widths.
- [x] CW-11 · Pin Oracle ADB Free image digests and architectures, and add destination TCPS addresses with server identity verification. Record the prerequisites for native archive and receipt qualification.
- [x] CW-11 · Add a TCPS qualification fixture for login, engine and PDB identity, permitted catalog and optional commit and rollback. Verify redacted failure output.
- [x] CW-11 · Qualify mutual TLS, catalog access, scoped writes, rollback and separate-JVM receipt recovery on pinned ARM64 ADB Free ATP. Record the MYATP source preflight refusal.

- [x] CW-06 · Use saved-connection catalog selections in the wizard for capture scopes, source table routes and message names. Verify roles, revisions, stale async replies, keyboard selection and focus.
- [x] CW-07 · Verify bound SQL Server 2025 CDC instance permissions, per-column change-table read grants, DDL history and fence INSERT. Cover per-column DENY and restored grants.
- [x] CW-07 · Verify PostgreSQL 17.12 publication and explicit historical slot preflight. Cover active slots, changed timelines and missing WAL while retaining slot records and LSNs.
- [x] CW-07 · Inspect installed distributed GaussDB objects read-only. Exercise native partition plans on a PostgreSQL model and reject openGauss through the product identity check. Retain the commercial write gate.
- [x] CW-07 · Preview mappings from an unsaved edit. Native standalone and three-node Ratis tests verify credential references, owner execution, revision and authorization checks, and unchanged slots and receipts.
- [x] CW-07 · Verify the readability of SQL Server 2025's maximum CDC LSN and each bound capture's minimum. Distinguish missing CDC role membership, direct change-table authorization and an unconfirmed retention floor.
- [x] CW-07 · Verify SQL Server 2025 destination schema bootstrap, normal receipt, snapshot and ownership privileges. Cover column DENY, snapshot-only requirements and absence of side effects.
- [x] CW-07 · Verify KingbaseES V009R001C001B0025 PG/UTF8 business and management schema bootstrap, effective column grants, per-column write revocation and unconfirmed row security.
- [x] CW-07 · Verify effective column grants on GBase 8c V6 S1.3.0B19 PG/UTF8 management and routed business tables. Report column storage, enabled row security and residual policies as unconfirmed.
- [x] CW-07 · Verify read-only permission plans for routed business tables, job and snapshot receipts and ownership in OceanBase CE 4.3.5.6 MySQL tenant. Exercise absent receipts and independent grant revocation.
