# Local accounts, roles, grants and token recovery

中文：[账号管理](../zh-CN/account-management.md). Related: [task grants](task-authorization.md), [audit](security-audit.md).

## Scope and interface

Administrators open **Accounts and grants** to create identities, edit roles and task scopes, disable or re-enable accounts, rotate tokens and delete accounts. VIEWER and OPERATOR cannot call account administration APIs. This page covers local bearer-token accounts. Deployments with multiple Controllers use shared accounts and sessions. [Shared access](shared-access.md)

VIEWER reads granted tasks, OPERATOR also controls them, ADMIN manages globally. An empty selected list grants no tasks; all current/future tasks uses `taskIds: null`. ADMIN cannot be scoped. Unloaded task IDs are retained for advance grants; wildcards are rejected.

The last enabled ADMIN cannot be disabled, deleted or demoted. Deletion retains audit identity: the token is revoked and the ID cannot be reassigned. Disabled accounts can be re-enabled. The directory supports at most200 identities including tombstones,10000 exact task IDs per identity; this is not an external-directory capacity claim.

## Configuration and managed authority

Default `accessMode: CONFIG` preserves startup configuration behavior. `authToken/users` may reference environment variables. The account page initially displays them read-only. Reviewing the list and explicitly enabling managed accounts transfers them into the durable directory.

Once activated, `controller.json` is authoritative, even if configuration still says CONFIG. Restart does not overwrite managed tokens/grants from old configuration. Changing a Secret/environment variable is not automatic managed-account rotation. Startup configuration still undergoes syntax/identity validation.

To remove bootstrap credentials after initialization, use [platform-managed.yml](../../config/platform-managed.yml): `accessMode: MANAGED`, no `authToken/users`, same controller/task directories. An empty directory without an administrator fails startup; it never creates anonymous access.

Linux and Docker deployments reuse the persistent directory. The managed Helm and native Kubernetes examples require initialized Controller storage and matching audit data. Reuse the initialized PVC when replacing the Pod. See the deployment evidence for the tested storage and rollout profiles. [Helm values](../../deploy/helm/rivomesh/values-managed.yaml) · [Native YAML](../../deploy/kubernetes/rivomesh-managed.yaml) · [Deployment evidence](../verification/README.md#lg-06-live-kubernetes-rwo-csi)

## Tokens and uncertain responses

The interface generates32 random bytes using browser crypto. Save the token and acknowledge that before submitting. Preview excludes it; lists/audit/responses never return tokens or their digests. New managed tokens require32–4096 visible ASCII characters; imported bootstrap tokens retain the24-character compatibility minimum. Use generated tokens rather than low-entropy strings.

Only SHA-256 token digests are durable; authentication compares digests. No new persistent browser credential storage is used. Closing the editor/directory or signing out clears token inputs. Follow existing [deployment security guidance](console-and-deployment.md) for transport and bearer protection.

Rotation immediately revokes the old token for subsequent requests. Successful self-rotation updates the page credential; disabling/deleting yourself signs you out. Permissions refresh on subsequent requests. Already accepted asynchronous operations may continue: revoking an identity is not pausing a dataflow. Task mutation commit checks the authorization revision and rejects stale callers with `AUTHORIZATION_CHANGED`.

After lost responses, unchanged drafts retry the same request identity/body. If the mutation committed and invalidated the session, sign in again and inspect the current directory. The server retains up to500 account mutation receipts; expired old requests still cannot bypass revision checks. If your self-rotation committed but its response was lost, use the previously saved new token. Do not delete state or modify synchronization checkpoints to fix login.

## Durability, concurrency and audit

Mutations require `expectedRevision` and `X-Request-ID`. Concurrent edits return `ACCOUNTS_REVISION_CHANGED`; reload and review. Identical retained requests do not reapply, and identifiers cannot be reused for another actor/body. Unknown fields and invalid scopes are refused.

Directory changes, version and audit outbox are atomically saved together. Audit chain and a persistent directory-version anchor follow. Unavailable audit fails management requests; already committed changes recover through the outbox rather than pretending rollback. Events record actor/action/subject/version, never credentials. The audit interface shows the affected task/account.

Local managed access stores the account directory in Controller format 2. At startup Rivomesh verifies the directory against its audit version anchor. Missing or mismatched state stops startup. Back up the Controller directory, audit store and configuration versions together. A consistent older backup can restore previously revoked credentials. Review grants, revocations and tokens after restoration, then compare the audit chain with the independently stored checkpoint when available. [Audit checkpoint](security-audit.md)

## Offline administrator recovery

If every administrator token is lost:

1. Stop the controller; retain its storage and audit data.
2. Prepare platform configuration pointing to the same directories. Supply a configured ADMIN/token through `authToken` (`legacy-admin`) or `users`; prefer an environment-provided random token.
3. Run:

   ```bash
   java -jar rivomesh-app-0.1.0-SNAPSHOT.jar recover-access config/platform.yml legacy-admin
   ```

4. The command requires the exclusive controller lock, restores only the selected configured administrator, preserves other identities and task intents, records `ACCOUNT_RECOVER`, and starts no workers. It refuses while the controller runs.
5. Start the service, sign in and review identities/audit. Other configured credentials are not all reactivated.

Missing/corrupt directory or mismatched audit is not mere token loss. Recovery does not bypass those guards; restore coordinated backups first. Do not manually lower state versions.

## API

ADMIN only. Mutations require JSON, `X-Request-ID`, `expectedRevision`.

| Method/path | Other fields |
|---|---|
| `GET /api/accounts` | Returns mode/revision/redacted identities |
| `POST /api/accounts/activate` | None; explicit durable management activation |
| `POST /api/accounts` | id,role,enabled,taskIds,token |
| `PUT /api/accounts/{id}` | role,enabled,taskIds; token is refused |
| `POST /api/accounts/{id}/token` | token |
| `DELETE /api/accounts/{id}` | None; retained identity soft deletion |

Common409 codes: `ACCOUNT_LAST_ADMIN`, `ACCOUNTS_REVISION_CHANGED`, `REQUEST_ID_REUSED`, `ACCOUNT_EXISTS`, `ACCOUNT_TOKEN_COLLISION`. Revoked tokens return401; account administration without permission returns403; ungranted task routes remain404.

## FAQ and evidence

**Will the old configured administrator work after restart?** Managed access does not resurrect it. Explicit offline recovery restores the selected configured administrator.

**Does deleting an account stop its dataflows?** No. Task intents are separate; an authorized operator must pause the dataflow.

**How do I revoke every task grant?** Select scoped tasks, clear selections/additional IDs and save. Do not choose all current/future tasks.

**Which store determines whether I can sign in?** With local managed access, check the directory and audit anchor in the Controller's persistent storage. With shared access, check the shared SQL authority from either Controller. [Shared access](shared-access.md)

The verification archive tracks account grants, session persistence, revocation and the tested deployment profiles. [Verification archive](../verification/README.md)

See [browser sessions](browser-sessions.md) for reload recovery, sign-out and invalidation of all sessions after directory changes.

## Standalone tenant cutover and recovery

Rehearse against local registry format 2 only. Shared JDBC and Ratis require separate procedures. Confirm cutover approval, clients, rollback point and operator before deployment. Review the [acceptance record](../sdd/018-multi-tenancy/acceptance.en.md) for business APIs still awaiting migration.

1. Freeze changes, drain tasks and flush pending audit events. Record each source position, destination receipt and configuration revision. Stop the controller and back up the complete data directory, task configuration, keys and audit store together. Verify checksums and the manifest, especially `controller.json`, `node-id`, `connections/`, `managed-files/` and any existing `workspace-writes/`. Offline inspection cannot distinguish an omitted ledger from one that was never created.
2. Set `APP` to the candidate release JAR, `BACKUP` to the read-only copy and `STAGE` to a new private directory outside the backup. Set `ADMIN_ID` to an enabled platform administrator ID. Choose one or more methods for the default tenant from `TOKEN`, `PASSWORD` and `OIDC`. Separate methods with commas, without spaces or duplicates. The example covers a token administrator and an OIDC-only member. Do not pass a password or token.

```sh
java -cp "$APP" io.github.rivomesh.platform.TenantPreflight "$BACKUP/controller.json" --local-resources
java -cp "$APP" io.github.rivomesh.platform.TenantMigration "$BACKUP" "$STAGE" "$ADMIN_ID" TOKEN,OIDC
```

3. Reconcile accounts, tasks, connections, file versions and CA references. Rehearsal stops with `TENANT_LOGIN_REQUIRED` if the administrator or any imported member lacks a matching credential. Check bindings and organization login settings before selecting the required methods. An empty, malformed or duplicate selection returns `TENANT_LOGIN_INVALID`. In the protected `permission-review.json`, `matchingLoginMethods` reflects local credentials and identity bindings only. Test sign-in separately in isolation. Replay the candidate with the same set of methods in any order. Require zero unresolved references, `openWrites`, `uncertainWrites` and `pendingWriteAudits`. Resolve outstanding requests in the original deployment, verify database receipts, drain audit writes and take a fresh backup. Never edit sealed records, retry SQL with an unknown outcome or transfer approvals automatically.
4. Confirm `installed=false` and compare `controller.original` byte for byte with the backup. Install `controller.candidate` as the controller file in an isolated copy only. Preserve permissions and the matching audit store. Block access to live sources, targets and cluster peers. Start the matching build and sign in again. Verify default membership, roles, object trees, changes, notifications and revocation across two tenants. Check old session invalidation, audit delivery, task IDs and unchanged checkpoints. Repeat after restart.
5. On failure keep writes frozen. Stop the instance and restore the matching binaries, configuration, controller state, audit anchors, journals and keys. Recheck authorization revisions, resource counts and source positions. If external writes or acknowledgements advanced after cutover, reconcile destination receipts with retained logs before selecting a recovery point. Never restore just the controller or rewind a slot by hand.

### Offline volume checks for development

Run before startup in step 4. Use two independent offline volume copies containing `controller/` and `tasks/`. The earlier `BACKUP` points to `$BACKUP_VOLUME/controller`. Replace only `controller/controller.json` on the prepared volume. Avoid hard links. Keep the staging directory outside both volumes and use the same login methods as the rehearsal.

The command compares files, the permission review and the candidate without writing. Keep writes frozen on `TENANT_VOLUME_NOT_VERIFIED`. Success covers only the volume contents. Check external replication slots, destination receipts and the original backup manifest separately. A platform administrator cannot export tenant checkpoints through the old business routes. Never substitute an empty baseline.

```sh
java -cp "$APP" io.github.rivomesh.platform.TenantVolumeCheck "$BACKUP_VOLUME" "$PREPARED_VOLUME" "$STAGE" "$ADMIN_ID" TOKEN,OIDC
```

Before development cutover, verify that the verification account can see every baseline task and that an operator can control each task to resume. Check `changedTaskConnectionRevisions` first. If nonzero, compare saved endpoints with the catalog individually and never replace them automatically. Verification reuses `RIVOMESH_TOKEN` by default. A separate request enters the default tenant and checks tenant-wide `TASK_READ`. To use a separate reader, set `RIVOMESH_DEV_TENANT_TOKEN_FILE` to a mode 0600 file containing its raw token on one line. An explicit override is authoritative. File or authorization failures block the refresh. Set `RIVOMESH_DEV_BROWSER_ORIGIN` including the path prefix for a configured browser entry. Use the full frozen baseline for the first `deploy/development/verify.py --compare-checkpoints` run. A new baseline from a partially authorized reader cannot verify other tasks.

### Tenant grants and node assignments

New accounts in a shared directory can sign in at any cluster entry without selecting a node. Roles, tenant membership and resource grants control business access. To scope node monitoring or runtime administration, select nodes for the corresponding permissions in a custom platform role. Account cards and the editor show existing node restrictions. Ordinary edits preserve them. Assigning the platform administrator or auditor role changes the account scope to all nodes.

In Accounts and authorization → Tenants, edit an existing tenant, select a user and permission, then search and select tasks or connections in that tenant. Selected grants apply only to registered tasks or connections within that tenant. Account format 2 also checks account grants. Removing the Member role drops its selected grants. With format 3, platform administrators can explicitly enter a tenant they belong to and cannot increase their own privileges.

Controller format remains 2. The account directory supports unified roles in format 2 and tenant grants in format 3. Existing standalone and shared installations with unified roles can keep tenants disabled. Configuration must no longer use `TASK_MEMBER` or `WORKSPACE_READER`. The server rejects format 1 and directories containing `taskRoles`, `workspaceRoles` or `importedRoles`. Never edit the version number or drop fields by hand. The offline rehearsal above also creates a tenant candidate. For shared JDBC, Ratis or installations keeping tenants disabled, convert old directories on a compatible release and verify effective permissions before upgrading. Restore the previous release and its matching backups together for rollback.

The offline candidate consolidates older task and workspace roles. Name collisions preserve separate grants and the existing unified role ID. Stop on `TENANT_ROLE_REVIEW_REQUIRED` and compare grants before and after conversion. Retain the original backup with its old fields for rollback.

After rehearsal, review `permission-review.json` in the private candidate directory. Compare original and candidate task scopes, login availability and unmapped permissions for each account. Restrict access to this file because it includes account identifiers. Investigate `TENANT_NODE_REVIEW_REQUIRED` before proceeding. Never clear node restrictions to bypass the check. Retry interrupted uploads or connection creation with the original request first. For offline reconciliation, run the following against a drained backup. The output contains only two resource directories and cannot restore the whole instance.

```sh
java -cp "$APP" io.github.rivomesh.platform.TenantStagingRecovery "$BACKUP" "$NEW_RESOURCE_COPY"
```

Use the same `cluster.tenantNodes` policy on all controllers. In this example worker-a is shared, worker-b allows two tenants and worker-c allows only north. Unlisted workers cannot run migrated tenant tasks. The policy participates in shared storage identity checks. Do not change individual nodes in a running cluster.

```yaml
cluster:
  tenantNodes:
    worker-a: ["*"]
    worker-b: [default, north]
    worker-c: [north]
```

Shared directories support sign-in, tenant selection and command ownership checks. Unavailable cluster actions are hidden. Restricted requests return `TENANT_LOCAL_REQUIRED` or access denied. Suspension blocks new requests. Refresh the tenant directory and wait for all assigned workers to confirm shutdown and checkpoints before restoring or archiving. Check the owner, lease, outstanding commands and configuration if confirmation is missing. Confirmed reactivation leaves stopped tasks stopped. On standalone instances, SQL and catalog queries share one concurrency limit. Connection tests have a separate limit. A cancelled or timed-out request releases its slot once the database worker exits.

Upgrade all Ratis nodes before changing tenant status. A Ratis transition verifies up to 200 assigned tasks. Exceeding this limit, an active handoff or missing stop evidence prevents the transition. JDBC tasks with transferred managed writer authority require separate checkpoint verification. Keep assignments and checkpoints intact.

### Platform health and role review

Platform administrators can inspect node health and historical metrics, edit supported runtime settings and view or download redacted diagnostic events. Node snapshots exclude task lists, connection details and raw logs.

Review existing tenant administrators before deployment. With account format 3, deployment automatically enables task viewing, creation and control, connection and file management and use, and audit summary access within their tenant. These defaults do not rewrite stored grants. Administrators can grant and revoke tenant business permissions for other existing members. Resource ownership, certificate ownership and node scope still apply. Format 2 retains its previous checks.

For a local controller backup with tenancy enabled and account format 2, inspect `tenantRoleReview` in the TenantPreflight output. `membershipsWithGrantGaps` counts user–tenant pairs whose tenant grants exceed platform grants. `missingPlatformGrantCounts` breaks them down by permission. `futureResourceGrantGaps` counts tenant-wide grants that exceed platform scope for future resources, even when the tenant has no resources yet. Review creator exceptions, node scope and resource availability separately. With tenancy enabled, `--local-resources` returns `localResourceInventory` instead of the initial default-tenant previews. Never apply these counts as grants.

### Tenant grants in account format 3

Open Tenant settings from the sidebar. Switching pages within the same tenant retains your draft. Switching tenants prompts you to discard it. Task progress tracks tables read or acknowledged during a snapshot and shows activity during streaming. Expand a subscription for its acknowledgement sequence and metric history.

Platform identities are administrator, auditor and member. Use the tenant selector next to Notifications to enter a tenant you belong to or return to the platform. Business access follows tenant membership. The six templates cover administration, development, operations, viewing, approval and audit. In format 3, tenant administrators can download tenant files and run native SQL on supported tenant connections under the saved database account’s privileges without a separate read-only profile. They can submit changes and approve changes from others. Self-approval is prohibited. New administrator appointments require confirmation. Platform audit shows platform events only. Switch to the tenant to filter changes or SQL executions. SQL summaries are redacted. Tenant administrators can inspect retained SQL text for their tenant. Use Accounts and authorization → Tenants for selected resources and custom roles. New direct SQL execution and approval grants require confirmation. Tenant administrators can use custom roles for the entire tenant or select individual tasks and connections. File and audit summary permissions apply tenant-wide. The platform controls invitations, administrator appointments and platform permissions.

For standalone account format 2 with tenants enabled, freeze writes, drain pending operations and audit events, stop the service and back up the complete volume, configuration, keys, drivers and image. Use a private copy and a new output path outside the controller directory.

```sh
java -cp "$APP" io.github.rivomesh.platform.TenantRoleMigration "$COPY/controller" "$STAGE"
```

1. Review each membership in the private `permission-review.json`, including node and creator restrictions, selected resources and tenant-wide grants covering future resources. Empty intersections grant nothing. Resolve `TENANT_CREATOR_REVIEW_REQUIRED` on the original release and repeat the backup and rehearsal. Former auditors require explicit appointment for platform audit access.
2. Check both SHA-256 digests. While stopped, verify that the copy's `controller.json` matches `controller.original` byte for byte. Atomically install `controller.candidate` with the same owner and private permissions. Keep the old volume. A migrated directory returns `TENANT_ROLES_CURRENT`.
3. Sign in again and verify the audit anchor, ownership, nodes, tasks, subscription acknowledgements and denied requests. Before any new writes, stop and restore the matching backup set if needed. After writes or checkpoint advancement, freeze writes and reconcile source positions and destination receipts before recovery. Never roll back the controller alone or use this command to replace live shared JDBC or Ratis state.
