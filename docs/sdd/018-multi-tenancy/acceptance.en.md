# RM-SDD-018 · Multi-tenancy

| ID | Criterion | State |
|---|---|---|
| AC-MT-01 | Map console route families, commands, persistence and access checks. | DONE |
| AC-MT-02 | Report formats, authoritative stores, unfinished work and unknowns without disclosing credentials. | DONE |
| AC-MT-03 | Require one owner per business object and reject missing or conflicting ownership. | DONE |
| AC-MT-04 | Separate identities from tenant memberships and grant revisions. | DONE |
| AC-MT-05 | Repeated default imports preserve grants and backups can be restored. | DONE |
| AC-MT-06 | Match decisions at the same revision across local, JDBC and Ratis stores. | DONE |
| AC-MT-07 | Removing one membership preserves the other. | DONE |
| AC-MT-08 | Platform administration grants no data access and the last tenant admin cannot be removed. | DONE |
| AC-MT-09 | Bound template and custom role delegation by the delegator's rights. | DONE |
| AC-MT-10 | Constrain ALL, selected IDs and creator privileges to the active tenant. | DONE |
| AC-MT-11 | Keep OIDC settings global and identify users by issuer and subject. | DONE |
| AC-MT-12 | Enrollment creates no membership and switching rechecks login method. | DONE |
| AC-MT-13 | Reject revoked tokens and obsolete grants. | DONE |
| AC-MT-14 | Review effective permission deltas per account. | DONE |
| AC-MT-15 | Hide tenant content from platform views. | DONE |
| AC-MT-16 | Keep tenant IDs immutable and reject stale edits. | DONE |
| AC-MT-17 | Handle zero, one and many memberships on login. | DONE |
| AC-MT-18 | Warn about drafts and clear dialogs, caches and pending requests on switch. | DONE |
| AC-MT-19 | Refresh grants on membership changes and prevent self-escalation. | DONE |
| AC-MT-20 | Allow tenant policies to restrict passwords, tokens and OIDC. | DONE |
| AC-MT-21 | Isolate URL, requests and responses across tabs. | DONE |
| AC-MT-22 | Switch tenants in both languages and themes. | DONE |
| AC-MT-23 | Scope credential rotation, tests, archival and creator grants. | DONE |
| AC-MT-24 | Separate file use, download and management and deny foreign versions. | DONE |
| AC-MT-25 | Partition metadata by tenant and grant revision. | DONE |
| AC-MT-26 | Scope query history, cancellation and drafts. | DONE |
| AC-MT-27 | Submitters may query and execute their approved requests. Prevent self-approval and require direct grants for direct execution. | DONE |
| AC-MT-28 | Reject foreign references in imports, previews and revisions. | DONE |
| AC-MT-29 | Run independently of sessions and verify ownership on actions. | DONE |
| AC-MT-30 | Restrict telemetry, downloads and cleanup to authorized tasks. | DONE |
| AC-MT-31 | Preserve ownership and versions through Ratis recovery. | DONE |
| AC-MT-32 | Reject concurrent stale JDBC updates. | DONE |
| AC-MT-33 | Verify execution on shared, assigned and exclusive nodes. | DONE |
| AC-MT-34 | Bound members, connections, file counts and bytes, tasks and concurrency. | DONE |
| AC-MT-35 | Reserve atomically and release once after failures or retries. | DONE |
| AC-MT-36 | Reject stale remote tenant, authorization and operation revisions. | DONE |
| AC-MT-37 | Check ownership, assignment and lease on takeover. | DONE |
| AC-MT-38 | Preserve pipeline IDs, journals, slots, positions and receipts. | DONE |
| AC-MT-39 | End subscriptions when access expires. | DONE |
| AC-MT-40 | Scope approval notices and read markers by recipient and tenant. | DONE |
| AC-MT-41 | Send task, node and CA alerts only to eligible recipients. | DONE |
| AC-MT-42 | Audit platform actions and restrict business details. | DONE |
| AC-MT-43 | Filter tenant audit before pagination and export. | DONE |
| AC-MT-44 | Resolve historical ownership without rewriting audit hashes. | DONE |
| AC-MT-45 | Block admissions before draining and suspending. | DONE |
| AC-MT-46 | Confirm resources and checkpoints before resuming. | DONE |
| AC-MT-47 | Preserve archived history and reject new writes. | DONE |
| AC-MT-48 | Remove old role fields only after migration and rollback tests. | DONE |
| AC-MT-49 | Allow transitional calls only with unambiguous ownership and current grants. | DONE |
| AC-MT-50 | Document deployment, verification and recovery in both languages. | DONE |
| AC-MT-51 | Reconcile default resource counts, references and grants. | DONE |
| AC-MT-52 | Exercise cross-tenant lists, direct IDs, caches and exports. | DONE |
| AC-MT-53 | Keep concurrent tabs and OIDC callbacks isolated. | DONE |
| AC-MT-54 | Test standalone upgrade and restart in isolated Docker. | DONE |
| AC-MT-55 | Verify grants and leases after three-node failover. | DONE |
| AC-MT-56 | Reconnect shared JDBC without duplicate migration. | DONE |
| AC-MT-57 | Verify CDC recovery boundaries and historical audit chains. | DONE |
| AC-MT-58 | Rehearse backup restoration and verify write boundaries. | DONE |
| AC-MT-59 | Migrate development only after approval and record cutover. | DONE |
| AC-MT-60 | Review release evidence and close outstanding acceptance gaps. | DONE |

## Initial evidence · 2026-12-15

- MT-01 TenantPreflightTest.reviewedSurfaceMatchesConsoleAndDispatch compared [the inventory](inventory.md) with ConsoleServer route families and four enums. Existing APIs still use global access.
- MT-02 A separate process read the development controller snapshot. Registry and account formats were both 2. Five user records, one active administrator, one organization binding and one role were present. Desired states were four running, two paused and eight archived, with zero pending operations or audit entries. Drain before cutover. Live workers, external clients, control backend, references, audit chain and CDC positions remain unverified. No migration ran.
- Run `java -cp <app.jar> io.github.rivomesh.platform.TenantPreflight <controller.json>` on a protected backup. Success indicates a readable local report only.
- MT-03 The preview indexes ownership by resource type and stable ID. Identical assignments replay safely and conflicts fail. Two-tenant fixtures cover unrestricted, selected and creator scopes. The development snapshot had one unrestricted task scope and no unmatched creator grants or missing task references. These counts confer no access. Online enforcement, lifecycle and persistence remain pending.

## Directory and admission checks · 2026-12-15

- TenantDirectoryTest covers administrator-only writes, idempotent retries, stale revisions, last-admin protection, self-grants, revocation, suspension, archive and local restart. GET /api/session/tenants/{id} checks the authenticated sign-in method and current membership. Optional X-Authorization-Revision rejects stale contexts. Tenant permissions constrain delegation. Business endpoints still use platform authorization.
- GlobalTaskStoreTest.tenantDirectorySurvivesJdbcReloadAndRejectsStaleWriters and RatisManagedAccessTest.tenantMembershipUsesTheSamePasswordSessionAcrossThreeNodes cover shared policy persistence and session reuse. Tenant revision checks passed. Failover remains open.
- The console test covers explicit roles and methods. Platform audit includes status, methods and bounded membership deltas. Existing business APIs still use platform grants. No automatic default assignment, per-tenant resource enforcement, worker draining, data migration or deployment.
- MT-14 / MT-51 TenantPreflight projects local task read and control grants, including creator access, onto default for enabled users. It reports aggregate account/task pairs and differences. Administrators and node-scoped users require explicit review. This compares in-memory candidates only. Shared state, other resource types and post-migration checks remain outstanding.

## Tenant settings and backup checks

- MT-07–12, MT-19–20, MT-42. Platform administrators invite accounts and appoint tenant administrators under Accounts → Tenants. Tenant settings uses GET and PUT /api/tenants/{id}/settings for existing members only. It exposes no platform account list. The server verifies membership and the actual login method before replay or mutation. Custom roles use the tenant permission list. Role definitions cannot grant the editor new permissions. Tenant administrators cannot assign, remove or redefine roles beyond their scope or change the reserved selected-grant membership. Status and administrator changes stay in the platform directory. Directory edits still require the shared revision.
- TenantDirectoryTest and the console tests cover distinct roles across two tenants, disallowed grants, removal of an assigned role, authentication method spoofing, scoped access and the delegated form. Custom roles currently apply to the entire tenant. Selected resource grants and live business isolation are pending.
- MT-02, MT-51. On a private offline local format 2 backup, append `--local-resources` to the preflight command. Both `connections/` and `managed-files/` must be present beside the controller. The check opens saved connections with the existing backup key and verifies file version counts, size, SHA-256 and pinned trust references. Treat any unresolved references as blockers. The report counts each file version once per referencing connection. Missing keys and damaged files fail without repair. ManagedFilesTest and TenantPreflightTest use temporary fixtures. This does not validate live trust chains, task pins or distributed stores.
- MT-13. Token rotation test for tenant settings checks the old bearer, cached principal, refreshed bearer and stale edit. Revocation of access to other business APIs still requires verification.

## Local rehearsal · MT-03, MT-05, MT-10, MT-14, MT-51, MT-52, MT-58

Use an isolated local format 2 backup with controller.json, connections/ and managed-files/. Run `java -cp <app.jar> io.github.rivomesh.platform.TenantMigration <backup-dir> <new-output-dir> <administrator-id> TOKEN,OIDC`. The output directory must be new and outside the backup. Keep it private. controller.original and controller.candidate contain sensitive control state. No application data is installed. The command does not copy the audit database, secrets, journals or checkpoints.

TenantMigrationTest verifies stable task state, fixed selected scopes, no implicit data access for the designated administrator, rejection of running tasks and dangling references, exact replay, migration audit and original controller restoration. The read-only local GET /api/tenants/{tenant}/tasks and /tasks/{task} routes require X-Authorization-Revision from the session directory. Existing business routes have not switched. New resources, multi-node ownership, unscoped grants, other administrators still need review. Never restore an old controller alone after audit or destination writes.

The isolated service started with the staged controller and appended ACCOUNT_TENANT_MIGRATE against the preceding audit revision. Another instance restarted with the byte-identical original controller and the matching pre-migration audit database. The original authorization revision and viewer scope were preserved. The fixture did not run CDC or replay destination writes.

TenantDirectoryTest covers membership independence, immutable IDs, stale edits and blocked template, custom and self grants. TenantMigrationTest edits the isolated default tenant and checks that task reads and tenant selection are denied immediately after removal. OidcBrowserLoginTest verifies no implicit enrollment and opposite admission decisions for the same account over OIDC and bearer token, both on listing and direct selection.

MT-04 and MT-13. GET /api/session/tenants/{id} issues the revision for X-Authorization-Revision. It binds the selected tenant version, user, login method, credential revision and platform grants. Other tenants can change independently. A rotated token fails with 401, a new token paired with the old revision fails with 409, and a fresh selection succeeds only while authorized. GlobalTaskStoreTest checks JDBC replay and RatisManagedAccessTest checks agreement across nodes. Shared business data has not been migrated.

MT-32. GlobalTaskStoreTest.tenantDirectoryConcurrentEditorsCommitOnlyOneRevision starts two SharedAccessStore editors at the same revision on in-process H2. One commits and the other gets AUTHORIZATION_CHANGED. Both read the same version and contents afterwards. Separate nodes and external databases remain unverified.

MT-17, MT-18, MT-21. TenantMigrationTest loads an isolated standalone candidate, checks the session, deep link and denied unscoped APIs. The console tests verify zero, one and multiple choices, distinct tab URLs, request cancellation, stale and mismatched responses, settings discard and revocation on refresh. This covers the tenant task index and settings. Existing deployments without default and platform administrators retain their current console. Shared storage cutover, writes, other resource screens and concurrent OIDC returns remain unverified.

MT-22. The console DOM test runs theme.js and switches tenants in Chinese and English with both light and dark themes. It checks the translated label, URL, heading and matching task list. Visual layout has not been checked in a real browser.

MT-23 / MT-24. TenantMigrationTest exercises standalone HTTP authorization for migrated connections and files. Creator receipts grant test, configuration and control only. Testing a CA-bound connection requires FILE_USER and same-tenant references. ManagedFilesTest checks broker trust ownership. FILE_DOWNLOADER and FILE_MANAGER are independent. Assign file roles explicitly after rehearsal. Console tests cover credential reset and role-specific controls. No live migration or worker execution was tested.

MT-24. TenantMigrationTest injects an ownership failure in a temporary store. After reopening, the file cannot be listed or downloaded. A changed payload is rejected and the original can resume. Standalone HTTP tests cover manager-only creation, idempotent replay and continued exclusion of unassigned files after restart. The console reuses the request ID after a lost response. Abandoned staged data is not automatically reclaimed.

MT-14 / MT-23. TenantMigrationTest covers a create-only grant, replay, changed payloads, foreign access, role fields and stale revisions. It saves a PostgreSQL address using a valid CA from the JVM trust store without connecting to an external database. Console tests check tenant products, pinned CA insertion and picker cleanup.

MT-23/25/26 evidence. TenantMigrationTest covers interrupted connection publication and standalone HTTP discovery, profile, history and cancellation with no active query. A global submitter cannot reuse these routes for a foreign connection. The console tenant switch test uses simulated responses to check drafts, objects, results and history, including a late response after the next tenant has rendered results. No live database or shared cluster was exercised.

MT-27 evidence. TenantMigrationTest checks denial of direct execution for submitters, denial of reads and execution for approvers, revoked approval rights and cross-tenant intent access. An isolated PostgreSQL 17.12 instance returned exactly two expected rows after approved execution by the submitter and direct execution by a separate account. Switching to a read-only tenant hides the change entry. Shared nodes and pending requests across cutover remain unverified.

## Standalone subscription and cutover evidence

- MT-13/39/40. TenantMigrationTest opens a real WebSocket, filters an unowned proposal, marks a visible notice read, rotates the token and receives reauthentication followed by closure. WorkspaceNotificationsTest isolates read markers by tenant and account. The console SSE test discards late frames after a switch. Cluster failover remains under MT-55.
- MT-27. Offline preflight refuses pending decisions, uncertain executions, missing audit delivery and mismatched node keys. Expired approvals no longer block rehearsal. The test checks unchanged encrypted bytes and absence of candidate output on failure.
- MT-41. Filter standalone task and certificate alerts by membership and ownership. Shared node delivery remains unverified.
- MT-50. [Standalone deployment, checks and recovery](../../en/account-management.md#standalone-tenant-cutover-and-recovery).

### Parallel verification

- MT-02 Local development was healthy with no shared cluster configured. Controller and account formats were both 2 with zero tenants. Desired counts were 3 running, 2 paused and 9 archived with zero pending audit events. Process counts do not prove drain. External callers, live workers, CDC offsets and destination receipts require verification before cutover. No deployment changes.
- MT-53 OidcBrowserLoginTest.concurrentCallbacksAfterMigrationKeepTenantChoicesBoundToEachTab exercised two concurrent logins. Authorized tabs shared the latest cookie. Swapped revisions returned 409, a disallowed login method 403 and replayed callbacks 401.
- MT-06, 31, 32, 55, 56 TenantSharedStoreTest compared one migrated revision across local, JDBC and three Ratis peers. It exercised independent writers, PostgreSQL 17.12 disconnects, leadership transfer, stale leases and snapshot recovery. Isolated fixture imports only.
- MT-42–44 TenantAuditTest exercised local filtering before pagination, exports, revocation, cursor isolation and unchanged chain hashes.

- MT-03, 08, 10, 15. TenantMigrationTest and TenantDirectoryTest cover platform-only administration, unknown owners, foreign references and stale grants. Selected grants intersect account rights and ownership. TenantSharedStoreTest compares matching revisions. Unsupported shared business routes deny access. Shared business validation remains under MT-23–27.
- MT-39, 40, 50. Streams recheck login, revision and scope on every tick. TenantMigrationTest covers closure on credential rotation and WorkspaceNotificationsTest covers inbox and read isolation. Both account guides describe deployment, verification and recovery.
- MT-14, 38, 51, 57, 58. TenantBackupTest exercises H2 journals and destination commit before acknowledgement, stale epochs, content conflicts and replay. Inconsistent configuration history and identity block migration. Review permission-review.json per account. External slots, destinations and post-cutover writes remain unverified.
- MT-23–26, 34–35. TenantStagingRecoveryTest verifies copy-only recovery. TenantQuotaTest covers membership, size, concurrent admission for the last file and retry. Browser tests discard delayed catalog and SQL responses.
- MT-54 Isolated tests/tenant-upgrade-docker.py verified selected grants over two connections, restart and offline rollback to the original backup with baseline 0c45ef27 and a candidate build.

- MT-02 Preflight distinguishes embedded and shared authorities and explicitly reports unresolved external dependencies. Live worker drain, external callers and the write freeze remain part of MT-59.
- MT-26, 27 An index lock confirmed an in-flight PostgreSQL 17.12 query. Foreign cancellation returned 403. The owner cancelled successfully, the query returned 409, and retry returned two rows. Only the owning tenant could see CANCELLED history. Shared routing remains disabled.
- MT-28–30 TenantTaskLifecycleTest covers local reference-only JSON preview, import replay, tuning, foreign access denial, lifecycle, restart, archive, metrics, diagnostics and scoped rotated-log cleanup.
- MT-33, 36, 37 TenantSharedStoreTest covers node policy, stale commands, conflicting authorization updates during takeover, recomputation and expired leases at task store level.
- MT-41 TenantAlertsTest exercised platform SSE with three loopback Ratis peers. A stopped peer generated an offline notice. The initial frame excluded business, CA and approval information. Tenant notices are restricted to authorized tasks and files.
- MT-45–47 Local TenantLifecycleTest covers selective worker shutdown, rejection without checkpoints or confirmation, no automatic start on reactivation, archive and retained history.

- MT-05, 06, 14, 51. TenantBackupTest checks restricted-node rejection, administrator visibility deltas and unmapped grants. TenantBackupSharedTest exercised H2 shared directory cold restore and Ratis resource restart with task YAML, encrypted connections and a pinned CA. Current bindings, history and archive checks retained v1 after v2 publication. Separate isolated fixtures, no live backend conversion.
- MT-34, 35 TenantQuotaTest covers zero limits, tenant isolation, cancellation and release after worker exit. Cross-node atomic counting remains unverified.

- MT-23–27 TenantSharedBoundaryTest covered 14 operations on two paths and two JDBC nodes, 56 requests in all. The shared directory permits tenant selection but rejects unverified local resources. This only proves rejection. Positive shared operations remain unverified. Late catalogs are discarded on switch and revocation.
- MT-34–37 PostgreSQL transactional admission and three-peer Ratis conditional writes covered last-slot contention, failure release, retry and leadership changes. Standalone SQL, catalog and probe limits were exercised. Shared queries remain disabled and have no verified cross-node accounting.
- MT-38, 57 Ran `tests/tenant-postgres-recovery.sh -o` with PostgreSQL 17.12 pgoutput and an independent worker. Two rehearsals preserved slot, confirmed position, destination receipt, journal digest and audit chain. Resuming on the original slot applied a pending two-row transaction once and emitted one migration event.
- MT-42–44 Additional dual-node JDBC and three-peer Ratis verification rejected unanchored authorization and damaged retained audit chains. Benchmark the cost of retained-chain checks at deployment scale.

MT-32 and MT-45. Two logical PostgreSQL 17.12 clients raced to update the same task and only one write succeeded. Three loopback Ratis nodes exercised takeover and concurrent quotas. Standalone suspension blocks admission immediately and distinguishes draining from stopped based on pending operations and Workers.

Isolated checks. All 31 tests in tests/postgres-query-tls.sh passed. Audit detail string rendering omits protected SQL and results while authorized detail retrieval is preserved. tests/tenant-postgres-recovery.sh used the original PostgreSQL 17.12 slot and applied the two-row downtime transaction once.

MT-30 and MT-52. TenantTaskLifecycleTest checks task lists, direct IDs and diagnostic downloads using the same account across two tenants. TenantSharedBoundaryTest revokes a grant during a standalone metrics read, returning 409 and then 403 after refresh. Both shared JDBC nodes deny disabled tenant operations. TenantMigrationTest and console tests cover catalogs, history, caches and late responses after a switch.

MT-43 and MT-52. TenantAuditTest exports audit records from two tenants using one account and checks both tenant and subject on every event. TenantSharedBoundaryTest checks scoped auditor navigation, node filtering and revocation across nodes.

MT-23 through MT-30 follow the rollout boundaries in the plan. Standalone checks cover successful business operations. TenantExecutionTrustTest confirms pinned MySQL source CA access after a three-node Ratis election, rejects foreign references, unassigned workers and stale writes, and preserves committed reservations. Shared JDBC checks deny local access via disabled business APIs. Shared SQL, file and task routes remain closed. These results do not demonstrate successful shared HTTP operations or readiness for cluster cutover.

MT-48 through MT-49. Role consolidation affects only the staged copy and preserves existing unified IDs. Checks cover the backup, naming collisions, task controls and candidate replay. Reader and script retirement still require actual migration and caller verification.

MT-45 through MT-47. TenantSharedLifecycleTest covers empty tenant transitions on two JDBC and three Ratis nodes, rejecting assigned tasks without authoritative records. TenantLifecycleTest stops local workers, checks checkpoints, confirms reactivation and prevents archive while a simulated query holds its permit. Archive succeeds after release.

MT-59 preflight. The standalone development directory has 14 tasks, with 3 desired running, 2 paused and 9 archived. No pending control operations or audit outbox entries were found. Active accounts include token and OIDC-only sign-in. On the drained copy, verify TOKEN,OIDC coverage, grants, unresolved SQL changes, external clients, checkpoints and target receipts. No live deployment was performed.

MT-45 through MT-47 update. TenantSchedulerTest runs two H2-backed service nodes with simulated workers and covers persisted stops, restart, missing checkpoint rejection, renewed confirmation, archival and unaffected peers. JdbcTenantDrainTest exercises lease expiry, idempotent receipts and configuration retention on PostgreSQL 17.12. TenantRatisDrainTest covers three local nodes, conditional writes, proof invalidation on registration and archive. Physical hosts and mixed-version clusters remain untested.

MT-59 isolated checks. TenantMigrationLoginTest covers multiple login methods and replay. TenantVolumeCheckTest uses synthetic volumes to reject running tasks, pending work and candidate changes. The live development volume remains untouched.

MT-60 interim regression. All 436 console, managed file and SQL change tests passed. The all-connector package passed tests/tenant-upgrade-docker.py with synthetic data for upgrade, selected connections, restart and rollback. A Ratis conditional write checks up to 1200 read-only keys and supports up to 200 tasks per transition. Upgrade all nodes before using the new protocol.

MT-60 isolated rerun. All 30 Java tests for tenant scheduling, suspension, shared storage, migration, backup and recovery passed without skips. The 15 tenant directory UI tests and 22 audit export and development deployment script tests passed. The live development volume was not switched.

MT-49. No external clients depend on the former business APIs. Retired the online role migration endpoint and console action, retaining historical audit labels. The development verifier checks six denied routes with the platform session and compares task state, connection bindings and subscription acknowledgments with an independent tenant token. Nine deployment checks and fourteen audit export tests passed.

MT-59. A maintenance window and independent volume migration were authorized. Read-only preflight found two stale bindings on one running task. Its source address and credentials differ from the catalog. Do not replace the task endpoint with the current catalog entry. Cutover also requires a separate authorized tenant operator.

## 2026-12-16 development cutover

- MT-48. The original format 2 directory had no retired role collections. All five pre-existing account records and unified roles matched the backup. Old formats are read only for offline conversion. Historical audit receipts are preserved. Startup rejects retired seed roles. Extended tests passed 91 cases with one standalone PostgreSQL case skipped. The native single-node Ratis fixture passed on rerun after an initial timeout.
- MT-59. Following authorization and confirmation of no external callers, paused three tasks, leaving two paused and nine archived. Verified the offline volume and configuration backup by SHA-256 and file comparison. Kept the original volume separate. On a network-isolated copy, created dedicated source and destination connections for rip_flow. Only the two binding IDs and revisions changed. Endpoints, credentials, journal path and other configuration were identical. Volume checks covered 10 active bindings, 14 task configurations and 22 versions. Imported default with TOKEN and OIDC. The audit outbox drained.
- MT-59. Temporary membership granted task reads and control of only the three originally running tasks. Revocation invalidated the previous revision in isolation. Cross-tenant list and direct ID calls returned 403 after deployment. All three RESUME commands succeeded. Two workers ran continuously and rip_flow returned to SNAPSHOT_DONE. Strict baseline comparison covered all 13 tasks with subscription receipts before and after resumption. For the remaining task only configuration and desired state were comparable. No business writes were injected or external source slots or target tables independently queried. Temporary membership was removed, the account soft-deleted and token rejection verified.
- MT-60. Development healthy with JAR SHA-256 `b77935a60a195a2486cc6d5c0f7d2306217f68e153e2c0ad3e57912a32e8dc07`. Final UI and script checks passed 436 and 23 cases respectively. Docker upgrade, restart and rollback passed in isolation. Freeze writes and reconcile external receipts and replication positions before any rollback. Do not directly restart the old volume. No shared cluster deployment.
