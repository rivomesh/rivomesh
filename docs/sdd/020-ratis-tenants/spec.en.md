# RM-SDD-020 · Ratis tenants and sign-in

- CT-01 Reject local activation on Ratis and verify sign-in and logout across three peers.
- CT-02 Claim the default tenant atomically, manage roles across peers and deny unauthorized access.
- CT-03 Inventory account revisions, block mixed-authority cutover and rehearse backup, migration and rollback.
- CT-04 Commit connections and ownership atomically across peers. Reject stale grants, quota conflicts and cross-tenant requests.
- CT-05 Verify task creation, execution, details and recovery against ownership and node placement.
- CT-06 Verify shared file versions, quotas and ownership and deny cross-tenant references.
- CT-07 Verify workspace queries, approvals, audits and notifications enforce tenant and connection grants.
- CT-08 Match standalone menus, reads, writes, diagnostics and recovery per role. Retain placement, node management and failover without silent degradation.
- CT-09 Support HTTPS IP origins and explicitly enabled internal HTTP sign-in. Pin callbacks and preserve provider TLS, state and replay checks.
- CT-10 Generate per-peer mTLS certificates, bootstrap material and cluster manifests for the selected namespace and replica count.
- CT-11 Separate listener, Service, NodePort and public URL in standalone and cluster deployments. Test path rewriting, cookies, pages and organization callbacks.
