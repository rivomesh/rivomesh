# RM-SDD-020 · Ratis tenants and sign-in

- [x] T-CT-01 Reject local activation on Ratis and verify sign-in and logout across three peers.
- [x] T-CT-02 Claim the default tenant atomically, manage roles across peers and deny unauthorized access.
- [x] T-CT-03 Inventory account revisions, block mixed-authority cutover and rehearse backup, migration and rollback.
- [x] T-CT-04 Commit connections and ownership atomically across peers. Reject stale grants, quota conflicts and cross-tenant requests.
- [x] T-CT-05 Verify task creation, execution, details and recovery against ownership and node placement.
- [x] T-CT-06 Verify shared file versions, quotas and ownership and deny cross-tenant references.
- [x] T-CT-07 Verify workspace queries, approvals, audits and notifications enforce tenant and connection grants.
- [ ] T-CT-08 Match standalone menus, reads, writes, diagnostics and recovery per role. Retain placement, node management and failover without silent degradation.
- [x] T-CT-09 Support HTTPS IP origins and explicitly enabled internal HTTP sign-in. Pin callbacks and preserve provider TLS, state and replay checks.
- [x] T-CT-10 Generate per-peer mTLS certificates, bootstrap material and cluster manifests for the selected namespace and replica count.
- [x] T-CT-11 Separate listener, Service, NodePort and public URL in standalone and cluster deployments. Test path rewriting, cookies, pages and organization callbacks.

## Remaining work

- T-CT-08 B and C accepted the cookie while A was offline. Session and tuning survived restart. Logout on C invalidated the cookie on A. All 438 console DOM tests passed. Chrome switched peers at one origin. It verified platform tenant selection and navigation, then task details, configuration access and start availability for a tenant admin, a scoped reader and an ungranted member. After a graceful B shutdown, the manager retained tasks and settings on C and the session on A. An isolated three-JVM test killed the elected leader and verified a higher term, same-origin browser access, replication to the restarted peer, revocation and logout. Eleven tenant identities matched standalone navigation, settings, tasks, connections, audit, configuration, diagnostics, metrics and recovery checks. Tuning waited for the final receipt. Only the administrator could archive and restore. After election a second peer read, previewed and committed tenant bindings. The test checked the final receipt, revision change, read-only denial and foreign reference denial. Target addition uses owner preview and offline approval. GaussDB DDL approval now uses recovery receipts. An uninitialized journal yielded no addition approval. Invalid addition digests and stale DDL approvals left the revision unchanged. Read-only replay reproduced the boundary and five added columns across two subscribed tables. Three peers with MySQL 8.4 and an external PostgreSQL 17 journal verified Redis Streams target addition after stop and lease expiry. B previewed and C submitted. The final receipt succeeded without changing the original PostgreSQL receipt. Standalone verification covered review, the apply receipt and the target predicate for a column, comment and partial index.
  - [x] Isolated verification passed for asynchronous review, changed transaction rejection, PostgreSQL application and cross-peer replay. `tests/gauss/cluster-ddl-model.py`
  - [x] Standalone and elected peers exercised credential rotation, managed CA upload, versioned download and use, task wizard preview and reference import, filtered audit and export. `tests/ui/tenant-resource-checks.mjs`
  - [x] Isolated MySQL and PostgreSQL validation covered matches, differences, cancellation, retries, repair and persisted audit. `tests/validation-barrier-run.sh`
  - [x] Custom platform role updated session policy across peers, could not manage accounts and lost write access after revocation. Stale audit authorization could not export events after election. `tests/ui/browser-ratis-election.mjs`
  - [x] Real PostgreSQL slot on three peers. Replaying validation across peers after recovery produced a single matching report and left the task paused. `tests/connectors/TenantPostgresRecoveryTest.java`
  - [x] Reproduced HTTP 503 when the rejoining former leader had no usable local voter configuration before revocation. Only this read retries for up to one second. Timeout blocks the write and no mutation is replayed. Nine directory tests and 12 consecutive post-election policy and revocation rounds passed.
  - [x] Added `GaussCnTenantAcceptanceTest` and verified rejection of business database and slot identifiers and invalid starting positions. The live case requires explicit opt-in.
  - [x] With shared accounts, the same admin cookie read logs and metrics for all three nodes before failover and after the old leader rejoined. All responses returned 200 with matching node IDs. A separate CONFIG run passed with a common token.
  - [x] Public access has a dedicated tab. One Ratis release covers the URL, Secure Cookie and explicit HTTP opt-in. Verified callback preview, publication and rolling restarts on three nodes, plus standalone callback changes in Chrome.
  - [x] Optional IP / localhost access for standalone and Ratis deployments, disabled by default. Chrome verified retained and stripped proxy prefixes and independent login and refresh on two direct ports. Organization sign-in uses the primary URL.
  - [x] Removed node selection from shared account forms. Verified cross-node authentication, preservation of legacy restrictions on edit and scoped platform role controls.
  - [ ] Follow the [plan](plan.en.md) with a dedicated GaussDB test database and slot to verify live DDL, cross-peer approval, resumed replication and confirmed CSNs on all primary DNs.

[Evidence](acceptance.en.md) · [Standalone comparison](plan.en.md)
