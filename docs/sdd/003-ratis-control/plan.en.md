# Ratis implementation order

RM-SDD-003 · v0.1 · ff82b84

1. Verify actual JVM-based commits, local durability, restart, snapshots and quorum faults, then connect the node directory. Use loopback networking for the initial test profile.
2. Migrate task transactions, accounts and sessions. Authorization and execution ownership use linearizable reads. Perform business I/O after commit with existing idempotent receipts and writer isolation.
3. Deliver authenticated membership, console operations and Linux, Docker, Helm and native StatefulSet deployment. Catch up before admitting voters. Drain and remove members before deleting Pods.
4. Verify console coverage against all public settings. Qualify original volumes, backups, sustained fault injection and capacity. Keep embedded data-journal replication as its own profile for permanent volume loss.

[Apache Ratis](https://ratis.apache.org/) · [Ratis membership changes](https://apache.googlesource.com/ratis/%2B/7214931166164c8207947dfa916c2e499e4d7b0e/ratis-docs/src/site/markdown/membership-change.md)

## Local node directory preview

Run on JDK 21 within one trusted host or one container network namespace. Use the existing console authentication configuration and a separate HTTP port, `dataDirectory` and `tasksDirectory` for each process. Set the same `cluster.id` and peer map in all three files. Give each process its own `nodeId`. For one node, list only that peer.

```yaml
cluster:
  id: local-ratis
  nodeId: node-a
  ratis:
    peers:
      node-a: 17101
      node-b: 17102
      node-c: 17103
```

Start each process with `java -jar <jar> serve <platform.yml>`. After a quorum is available, sign in as an administrator and open the node registry, or inspect `controlBackend`, `nodes` and `localNodeId` in `GET /api/nodes`. Raft logs go to standard output and error. Read them through the service log collector or `docker logs`. Check the ports, persisted member identity, peer map and `/readyz` if startup fails.

Each process keeps a Raft log, snapshots and a rebuildable H2 projection under its own `dataDirectory/ratis-control`. Reattach that directory when restarting. The preview uses IPv4 loopback for peer traffic. The three-peer failover test starts after all peers have caught up. Ratis guards against accidental volume formatting by restricting votes from blank peers. The admission and resize workflow must account for catch-up before relying on a new vote. [Apache Ratis RATIS-1995](https://github.com/apache/ratis/pull/1261)

This profile provides node observations across endpoints and local task control. A process in a minority starts its HTTP endpoints. `/healthz` reports liveness, while `/readyz` returns 503. Workers wait for a quorum-confirmed registration. An independent watchdog terminates local Workers after the registration deadline and waits for the old process to exit before resuming from the original task journal. An enrolled directory requires the Ratis configuration before its tasks can be started.

The first execution attempt binds a task ID to its node and original control directory. A copy of that task on another node or a replacement directory registered under the same node ID is refused before startup or a mutating operation. Keep the control directory, owner identity file and task journal when restarting the original owner. Enable the command key for shared task commands and recovery queries. Shared account authority is tracked under T-RT-04. CDC payloads and task checkpoints use the configured task journal.

## Enable mutual TLS across separate addresses

Use the same `peerAddresses` membership and cluster ID in each member's `platform.yml`. The example uses one port across separate hosts. Each host sets its own `nodeId` and private data directory.

```yaml
cluster:
  id: warehouse-control
  nodeId: mesh-a
  ratis:
    commandKey: ${RIVOMESH_RATIS_COMMAND_KEY}
    peerAddresses:
      mesh-a: mesh-a.internal:19111
      mesh-b: mesh-b.internal:19111
      mesh-c: mesh-c.internal:19111
    tls:
      certificate: tls/peer.pem
      privateKey: tls/peer.key
      caCertificate: tls/ca.pem
```

Issue each member a certificate with its advertised DNS name and both the server and client uses. Restrict the Raft listener to the private cluster network and use a CA dedicated to cluster members. Resolve paths relative to `platform.yml` or use absolute paths. Give each process access to its own private key. Recover a volume with the original membership and CA. Treat the TLS and loopback profiles as distinct installations. [Apache Ratis mutual TLS](https://ratis.apache.org/logservice/security.html)

## Change voting membership in the console

For a new dynamic profile, set `cluster.ratis.dynamicVoters: true` on the initial voters. Use a dedicated mutual TLS CA, separate certificates, `tls.peerCertificateSha256` and one shared command key. Each certificate needs the advertised DNS SAN and server and client authentication usage. Run `openssl x509 -in peer.pem -outform DER | shasum -a 256` to compute a fingerprint. Retain the original Raft directory and startup profile on restart.

Configure the candidate with the same cluster ID and command key. Seed it with reachable current voters’ Raft addresses and fingerprints. Set its own `joinAddress` and include its certificate in the pin map. Generate a one-time code with `python3 -c 'import secrets; print(secrets.token_urlsafe(32))'` and set its digest as `joinCodeSha256`. Start the candidate, then open **Node registry → Ratis voting members** on an existing console and enter its ID, Raft address, certificate fingerprint and pairing code. The candidate starts with an empty Raft configuration. Ratis catches it up before adding it to the voting group. Check the receipt from any entry. In managed access mode the new member uses the shared account directory after admission.

Transfer tasks before removing a voter. Confirm removal in the console and wait for an applied receipt before changing infrastructure replica counts. The remaining peers revoke the retired certificate. Reusing a node ID or StatefulSet ordinal requires a new certificate, pairing credential and data directory. A two-voter group needs both votes to commit writes. Three voters require two, and five require three. Restart a recovered voter on its original directory with its original certificate. [Ratis membership changes](https://apache.googlesource.com/ratis/%2B/7214931166164c8207947dfa916c2e499e4d7b0e/ratis-docs/src/site/markdown/membership-change.md)

## Deploy with Helm or the native StatefulSet

The native sample uses namespace `rivomesh`, StatefulSet `rivomesh-raft`, and three members. Helm derives addresses from its release name, namespace and `ratis.clusterDomain`. With these defaults, ordinal 0 needs `rivomesh-raft-0.rivomesh-raft-peers.rivomesh.svc.cluster.local` in its certificate SAN. Issue the other certificates for their respective ordinals. Create these Secrets in the chosen namespace before deployment.

- `rivomesh-auth` contains the console credential under `token`.
- `rivomesh-ratis-control` contains the Base64-encoded 32-byte command key under `command-key`.
- `rivomesh-ratis-tls` contains `ca.pem` and the `<pod>.pem` and `<pod>.key` files for each member. For example, use `rivomesh-raft-0.pem` and `rivomesh-raft-0.key` for ordinal 0. Each container mounts its own certificate and private key.

Choose one of these commands from the repository root. To select the built image, set Helm's `image.repository` and `image.tag` or edit `image` in the native manifest.

```bash
helm upgrade --install rivomesh-raft deploy/helm/rivomesh \
  -n rivomesh --set ratis.enabled=true

kubectl -n rivomesh apply -f deploy/kubernetes/rivomesh-ratis.yaml
```

The headless service publishes peer addresses before readiness so members can resolve one another while forming quorum. Each member uses its own `data-rivomesh-raft-<ordinal>` claim. Multi-member groups use a PodDisruptionBudget to protect quorum during voluntary evictions. Scheduling prefers separate hosts. Recreate Pods one at a time to apply a new configuration and retain each original volume. Use `kubectl -n rivomesh logs rivomesh-raft-0` and Pod readiness to inspect startup. When updating the build, check quorum, recreate a Pod and verify recovery on its original claim before proceeding with the next. Choose the static member count at initial deployment. Change member eligibility through T-RT-05 before adjusting the replica count on an initialized group.

For a dynamic Helm profile, set `ratis.dynamicVoters: true` and set the initial voter count with `ratis.bootstrapReplicas`. For each candidate ordinal configure `ratis.joiningNodes.<ordinal>.codeSha256`, `seedOrdinals`, and the certificate pin in `ratis.peerCertificateSha256` keyed by Pod name. Add the certificate and candidate entry before increasing `ratis.replicas`, then approve admission from an existing console. To scale down, transfer all tasks from the highest ordinal and wait for its completed removal receipt before lowering the replica count. Retain the old PVC for backup and inspection. Archive the retained claim before reusing its ordinal, and give the candidate a fresh volume, certificate and one-time credential.

For a manually managed release, render and apply the native manifests as follows. Keep the generated manifests with the input values and update them in the same order when scaling.

```bash
helm template rivomesh-raft deploy/helm/rivomesh -n rivomesh -f ratis-values.yml > ratis.generated.yml
kubectl -n rivomesh apply -f ratis.generated.yml
```

## Cross-node handoff acceptance sequence

1. Store the approved handoff intent in Ratis and bind the task revision, current owner, recipient, both registration epochs, journal identity and request ID.
2. Reuse the external journal handoff protocol to freeze the original writer, pin its checkpoint and writer epoch, and retain the native receipt for retries.
3. Verify every destination fence and retain its receipt before granting the recipient Worker permission to start. Keep ownership pinned for any destination that requires a verified offline migration.
4. Commit recipient admission in Ratis. Reuse the original intent on retry and recheck receipts when a response is lost or only some destinations have committed. The Raft commit index and destination writer epoch advance independently.

## Run a reviewed handoff on the recipient

The current handoff profile uses a MySQL source, an external PostgreSQL task journal and transactional SQL destinations with native writer fencing. Ratis stores the control state. PostgreSQL stores task data for pipelines that select this external journal. With three voting processes, two surviving peers can coordinate a handoff when the original node is offline.

Set `journal.mode: EXTERNAL`, `managedWriter: true` and `splitStoreHandoff: true` on the original task. Initialize the original writer once with `java -jar <jar> init-writer <original-task.yml>`. On the recipient import the same task ID, source, destinations and journal configuration, with its own `nodeId` and a new `journal.writerAssignment` UUID. Keep the recipient stopped.

1. Stop the original task when its node is reachable. Wait for its journal lease to end and for the journal and destinations to share a drained checkpoint.
2. On the recipient open **Ratis task handoff**. Enter the original node and its writer UUID. Review the journal epoch, transaction sequence and destinations.
3. Confirm the handoff. Ratis records the request, the external journal retires the original assignment, and each destination advances its writer epoch. Resume the same approved request from the recipient after a failure. The dialog loads the retained request when reopened.
4. Once ownership is confirmed, start the task on the recipient. The retired directory and writer assignment cannot regain the task. A common checkpoint and native destination fencing are required before the recipient may start.

Run `python3 tests/ratis-worker-recovery.py --handoff` to verify loss of the original node, a failed destination fence, restart on the recipient, replay of the original request and refusal of the old Worker.

## Use a shared browser session

With the same command key on the fixed group, Ratis stores encrypted sessions created by token login. A browser stays signed in when another entry serves the same console hostname or a controller restarts. Logout at one entry revokes the session throughout the cluster. A minority node returns `CONTROL_STORE_UNAVAILABLE` when it cannot confirm the session.

Configured-account mode requires matching accounts and session policies across peers. Serve all entries under one public HTTPS hostname through a load balancer. Browser cookies are host-bound, so direct access through different hostnames creates a separate session on each hostname.

## Claim a cluster and manage shared accounts

Start with fresh Ratis control directories. Set the same command key and claim digest on each control node. Run `python3 -c 'import secrets; print(secrets.token_urlsafe(32))'` twice to generate independent credentials for initial claim and optional recovery. Store them privately. Run `printf '%s' "$credential" | shasum -a 256` for each credential and put the digests in the deployment configuration.

```yaml
accessMode: MANAGED
sessions:
  publicOrigin: https://console.example.org
cluster:
  ratis:
    managedAccess: true
    commandKey: ${RIVOMESH_RATIS_COMMAND_KEY}
    bootstrapCodeSha256: <bootstrap-sha256>
    recoveryCodeSha256: <optional-recovery-sha256>
```

Keep the membership and mutual TLS settings described earlier in this guide. For Helm set `ratis.managedAccess=true`, `auth.mode=MANAGED`, `auth.legacyTokenEnabled=false`, `sessions.publicOrigin`, and the corresponding digest values. You can omit the recovery digest at deployment. Once the entries can reach quorum, open the initial setup page under the public HTTPS hostname and enter the claim credential, administrator ID and chosen password. The cluster creates the administrator and consumes the claim credential in the same commit. Use **Accounts** to manage users, scopes and passwords. Requests using a browser session check the current authorization revision.

## Configure organization login and recover access

As the claimed administrator, open **Accounts → Organization sign-in settings** and enter the provider details. The authorization and token URLs use the issuer's HTTPS host and port. The flow uses RS256 signature verification and authorization-code PKCE. Register the callback URL and optional back-channel logout URL shown by the console, then bind an existing account using the issuer and subject. The page reports the Ratis-applied revision. Rotating the secret or disabling the provider invalidates sessions issued with the old configuration. The client secret is encrypted at rest. The page and read endpoint report whether a secret is configured.

If the administrator loses access, stop the local control process and preserve its original control directory. Keep the remaining members available in a multi-node group. The temporary local Raft peer still requires quorum. From a local terminal under the same operating-system account, run `java -jar <jar> recover-ratis-access <platform.yml> <adminId>` and enter the one-time recovery credential and new password at the prompts. A successful reset consumes the credential, revokes old sessions and commits a shared audit event. Restart the service after the command exits. On a single-node installation, stop the service first and use its original control directory.

## Submit task commands through another entry

Set `cluster.ratis.commandKey: ${RIVOMESH_RATIS_COMMAND_KEY}` on each node of the fixed-member Ratis group. Use the same Base64-encoded random 32-byte key. The current profile uses identical configured accounts on each node. The task owner checks the account revision and permissions before applying a command.

To enable this profile for an existing fixed group, stop all nodes before starting them with the same key and queue limit. After the shared command policy is committed, a node with a missing or mismatched key stays unready. Restore its configuration and restart the node to resume with the retained command receipts.

In the node registry, expand **Registered cluster tasks** to see one entry per owned task, including tasks with staged copies on other nodes. The console marks expired observations. The catalog is paginated. Request `GET /api/cluster/tasks?limit=20` and use the returned `next` as `after` at another endpoint under the same account.

Administrators can start and stop registered tasks and read their command receipts. Surviving entries can submit while the owner is offline if a control quorum is available. A committed STOP or PAUSE holds Worker startup after the owner returns until the command is processed. Use **Check command receipt** after a console refresh or request `GET /api/tasks/<taskId>/control-commands/latest` to find the latest submission.

Configuration updates and history restores use the same queue. Large requests are encrypted in segments before publishing the command. Replay the original request ID to see the same submission. Read its status at `GET /api/tasks/<taskId>/control-commands/<requestId>`. Ratis stores the encrypted request and an execution summary. The owner applies it with the existing YAML, revision checks, native execution and durable local receipt.

Other endpoints can read the latest redacted configuration published by the owner at `GET /api/tasks/<taskId>/configuration`. The response includes `ownerNodeId`, `observedAt` and the revision. The snapshot remains readable while the owner is offline. Submit edits with the displayed revision so the owner can check the current one before applying them.

Open **Configuration & history** in the registered task catalog to preview changes, page through historical configurations and review the impact of a restore. The owner answers using the current YAML, existing credential references and task revision. These queries have a separate, time-limited channel. An offline owner returns `OWNER_QUERY_UNAVAILABLE`. Committed task commands can still wait for the owner to return.

With this profile enabled, the cluster checks logical resources before admitting a Worker. Ratis commits task ownership and its reservations together. Different tasks cannot reuse a MySQL `serverId` on the same logical cluster or candidate endpoint, or claim overlapping target business namespaces. Tasks can share a metadata namespace. A conflicting start returns `REPLICATION_SERVER_ID_COLLISION` or `DESTINATION_OVERLAP` before a Worker starts. Each task retains its claims across restarts. The destination adapter continues to enforce its native writer fencing. Run the same build on all nodes in this profile. Rolling upgrades are covered by T-RT-06.

Select **Security audit → Cluster task and security events** to see admission, owner acceptance and final outcomes. The command transition and audit event commit together. Read `GET /api/cluster/audit` and use `after` and `through` to export the same window through another endpoint. Login, logout, OIDC, account changes and access denials first commit to the local audit and are then mirrored asynchronously. Each mirrored event identifies its original node, audit store, sequence and hash. A minority node records locally and resumes mirroring from its cursor after quorum returns. If local retention has removed waiting events, the shared chain records `RATIS_SECURITY_AUDIT_GAP`. Use that boundary to check any external audit archive. Open **Local node security events** for the complete local trail.

## Handle a SQL failure through another endpoint

Open **View pipeline** in the registered task catalog and locate the failed destination and transaction. To skip it, pause the full pipeline, wait for its Worker to stop, then review and explicitly approve the complete transaction. A destination-only pause returns `SKIP_REQUIRES_PIPELINE_PAUSED` when a skip is attempted. Resume the destination and pipeline as their states require, then check subsequent checkpoints and the recorded gap. Retrieve review and skip receipts from any endpoint.

Read a committed recovery receipt through any endpoint at `GET /api/tasks/<taskId>/recovery-receipts/<requestId>`. The endpoint checks task and original-node permissions and returns the action, outcome and evidence references. Ratis retains the review receipt with its encrypted failure summary. Raw and normalized rows remain in the owner’s evidence store. To move a volume, stop every process writing to it, restore the complete directory from a retained backup with its identity intact, then restart with the same membership. The Docker fixture verified that the original raw failure rows were identical after restoring onto a separate volume.

After pausing the Kafka pipeline, open the failing destination and select **Review Kafka receipts**. The command verifies the native commit records and content hashes of preceding acknowledged transactions. Retrieve a committed receipt using the same request ID after the owner goes offline. A partial publication returns `KAFKA_RECOVERY_PUBLICATION_UNCERTAIN` and leaves the destination position and original failed payload intact.

After configuring a dedicated Kafka control topic, preview the same recovery notice through any endpoint. The console shows the native topic ID, failed transaction sequence and notice digest. Preview checks the current failure again and rejects a plan after a partial publication. Run **Review Kafka receipts** again if an earlier receipt lacks its configuration version.

Set `kafkaPhysicalOwnershipEvidence: true` and the shared command key on Ratis execution nodes. On Helm use `platform.kafkaPhysicalOwnershipEvidence=true`. Create the task with a selected owner so it has a durable configuration version. A restarted Worker signs subsequent Kafka commits for that configuration and execution lease. Pause and run a fresh recovery review, then check **Kafka physical receipt** through any entry. An earlier receipt can pass verification if it includes proof for the same version and topic. Recreating a topic with its old name invalidates the old proof.

### Approve and dispatch a Kafka recovery notice

Set `cluster.ratis.fixedKafkaRoutes: true` and `kafkaPhysicalOwnershipEvidence: true` on each member of a new Ratis group. Use the same command key. On Helm set `ratis.fixedKafkaRoutes=true` and `platform.kafkaPhysicalOwnershipEvidence=true`. The cluster pins this policy at startup. Create each Kafka task in the console with an explicit owner, `kafkaHistoryFromFirstSend: true`, a local task journal and `messaging.physicalTopic` for each Kafka destination. Check the digest of the actual Kafka cluster identity and the topic UUID. The UUID-addressed publication fixture uses Kafka 4.1.2 with TLS and SCRAM. Business and recovery-notice topics are fixed at creation. Ordinary pipelines continue to use their existing profiles.

Give the failing destination a dedicated control topic. Configure its writer and credentials through `kafkaNoticeWriters` on the execution node. The business identity still handles business data and read checks. Pause the pipeline, verify the predecessor, review the notice, record approval, run sender preflight and submit dispatch. A notice writes to the control topic only. A terminal skip requires a reason and proof that the failed transaction was refused before sending. If the broker commits and the local journal rolls back, the receipt is shown as unconfirmed. The recovered owner checks the broker commit for the original request and completes the journal update. Repeating the same request does not add another notice. After a same-name topic replacement, the original task remains bound to its original topic ID. Use a controlled migration to bind the replacement in a new task and renew approval. Preserve the task volume and original receipts so journal identity can be checked before recovery.

Use **Cancel validation** from another endpoint while validation is running. Validation and cancellation retain separate receipts. Other conflicting writes wait for the active workflow. Repair and recovery cancellations retain their existing owner, revision and scope checks.

Run `python3 tests/ratis-worker-recovery.py --routed` to verify an offline owner, submissions through surviving entries, startup ordering and continuation from the retained source position.

## Create and place a task through any endpoint

Select the execution node in the creation wizard or before YAML import. API callers can include `ownerNodeId` in the `POST /api/tasks` body. Open the registered task catalog or use **Check command receipt** in the confirmation to inspect the outcome. Created tasks stay stopped until a separate start command.

1. Submit a new task through any endpoint for a selected execution node. Validate the registration epoch, execution capability and original data directory identity. Admit one assignment when concurrent requests compete for the same task ID.
2. Validate the YAML on the execution node and commit its logical resource reservations with the assignment. Publish the effective revision and receipt after loading the configuration. Show the new task as stopped and require the usual start command and admission checks.
3. Disconnect the submitting endpoint after submission and look up the same request ID elsewhere. The native fixture forces the owner to restart before import, then completes the pending request using its original directory. A committed local creation receipt can be used to finish the shared receipt after another restart.

## Restore an original node volume

1. While the node is available, record its ID, task ownership, active configuration version and last successful source checkpoint in the console. Before a planned shutdown, pause tasks executing on that node and confirm the Workers and observations have stopped advancing.
2. Stop the controller process before taking its backup. Retain the complete `dataDirectory`, task configuration and external validation archive directories, and the platform YAML. Back up any task journal on a custom path separately. For an external journal, retain the common checkpoint using that database's backup workflow. Retain environment references and their values in the deployment's secret store and restrict access.
3. Confirm the old process is shut down, mount the restored copy at its original path, and preserve permissions and directory identity. Start with the original node ID, membership and command key. Verify registration, task ownership, failure evidence and recovery receipts through another endpoint. Restore one member at a time to keep a voting majority available.
4. If Raft rejects a snapshot checksum or its index is below the required boundary, preserve the current volume and verify the retained backup. Deleting the failed snapshot can remove information required to reject a rollback. Resume writes only with a task journal that proves the destination acknowledgment chain. For an external journal eligible for transfer, use the handoff workflow to verify the native writer epoch.

The Docker fixture restored from an original backup to a separate volume and compared the original failure rows. Coordinated cluster configuration and key backups and the recovery UI for lost volumes remain open under T-RT-08.

## Back up and restore an encrypted task configuration

Open **Configuration & history → Encrypted configuration backup** and supply a separate Base64-encoded 32-byte key to download the current task configuration as encrypted JSON. Generate a key with `openssl rand -base64 32` and store it separately. To restore, open the same task, select the archive, preview the changes, stop the task and confirm. The console shows changed paths and whether existing journal state can be reused. Restore checks the task ID, configuration revision and journal identity. The archive includes the original task configuration and credential references. Use the separate backup procedures for external secret values, the Ratis control directory and data journals.

## Maintain configuration in the console

| Settings | Console | Review, activation, and access |
| --- | --- | --- |
| Sources, destinations, mappings, connection settings, journal mode, quotas, DDL and recovery policies | **Pipelines → Configuration & history** via form, advanced JSON, or YAML/JSON import. Create new tasks in the wizard or import a complete V1 configuration. | An administrator validates against the active owner. Publish edits against the current revision. Plan a migration for identity or offset changes. Read command receipts and applied configuration across entries. |
| Capacity, concurrency, Worker heap, control threads, polling, report and local audit retention, archive reclamation, and new-task start behavior | **Node registry → Node runtime settings**. | An administrator reviews and publishes a revision. The destination stages it on its original volume and reports that a restart is required. Restart through the deployment and verify the active revision and actual capacity. The publication is audited in the cluster. |
| Full node deployment profiles | Upload YAML or JSON in **Node runtime settings → Deployment profile**. | Review node and cluster identity and both the loaded and published revisions. Ratis stores the fingerprint and audit record. Apply the original file through the deployment and verify its active fingerprint once the node is ready. |
| Accounts, permissions, OIDC and client secrets | **Accounts**. | Ratis commits shared accounts and OIDC revisions. Credential changes use the current authorization version. |
| Admission, removal and certificate fingerprint binding | **Node registry → Ratis voting members**. | Check loaded fingerprints, CA and expiry in **Node runtime settings → Certificates and command key** before approving a joining credential. Ratis catches up the candidate before admission. A certificate replacement uses a controlled transfer, retirement and admission of a member with the new certificate. |
| Failure recovery, comparison, repair and skip | **Pipelines → Task details**. | Actions check their revision, evidence and permissions and publish a receipt. |
| Encrypted task and node backups | **Configuration & history** and **Node backup and recovery**. | Download and preview with authorization checks. Recover the node with the original volume and the offline recovery command. |

The deployment profile provides the initial listener, voter set, persistent volumes, CA, command key and claim digest. Use ordered membership changes to update a running group. Restart staged nodes using the Linux service, Docker or Kubernetes deployment.

## Back up node configuration and recover the original volume

Open **Node registry → Node backup and recovery** and choose a member with a current lease. Download the encrypted JSON with a separate Base64-encoded 32-byte key. Preview the cluster, node, original volume identity and Raft applied index from another entry. The archive holds the effective node configuration, command key, that node’s TLS files and currently available values explicitly granted by `workerSecretReferences`. Keep the key separately. Certificates, command keys and Worker credential values stay in the encrypted profile. Cross-entry transfer uses an ephemeral recipient key. The archive key stays at the entry processing the current request. Generate one with `openssl rand -base64 32`.

Take offline copies of the original controller volume and task configuration volume. Use the respective backups for external journals and targets. Record the backup time and volume identity. Verify the remaining voters can maintain quorum and retain the required commits during recovery. Compare the applied index with the collection order of the archive and volumes. Execute as the original service user.

```bash
java -jar rivomesh-app.jar restore-ratis-node-config \
  node.rivomesh-node-recovery.json /path/to/controller-copy /path/to/tasks-copy /path/to/new-config
```

Enter the backup key at the terminal prompt. The command checks the original controller volume, Raft identity and controller lock, then writes a new private configuration directory. Restore both volumes at their original paths and retain the node ID and network addresses. Confirm the original Worker has stopped and environment parameters match before starting the node with the recovered `platform.json`. If the disk cannot be recovered, choose **View recovery steps** for the affected task in the cluster task catalog. Assess managed handoff for an available external journal. For a local-only journal with no usable volume or backup, review source and target contents and source log availability before creating a separate reinitialization task.

## Store task journals in an independent data group

This profile stores an independent copy of a local H2 task journal. The data group and control group use distinct IDs, ports and persistent directories. Give each data member a profile with the group `id`, its `nodeId`, a `dataDirectory`, and the `peers` addresses. Across hosts, use a dedicated trust domain and mutual TLS. Set `tls.certificate`, `tls.privateKey`, and `tls.caCertificate` per member. Use loopback only for local tests. Inject a separate Base64-encoded 32-byte key on the publishing and recovery hosts through the variable named by `archiveKeyEnvironment`.

Run `java -jar rivomesh-app.jar ratis-data-peer replica.yml` on each of three data members. For planned recovery, stop the original Worker and wait for its journal lease to expire. Use the actual task configuration on the owner. Capture and stage the archive with the commands below. Read the current operation ID with `ratis-data-head`. Use `-` as the expected previous revision for the first publication. On interruption retry with the identical source archive, expected revision and request UUID.

```bash
java -jar rivomesh-app.jar ratis-data-capture task.yml task-journal.zip
java -jar rivomesh-app.jar ratis-data-publish replica.yml task.yml task-journal.zip - "$request_uuid"
java -jar rivomesh-app.jar ratis-data-head replica.yml task-id
java -jar rivomesh-app.jar ratis-data-stage replica.yml task.yml "$request_uuid" /path/to/empty-output
```

Publication requires a data majority. Restore verifies the task fingerprint, journal generation, lease epoch and capture sequence. It writes to a new directory. The current limits are 6 MiB compressed and 128 MiB unpacked. Confirm the original Worker has stopped and reconcile the native destination receipts before mounting the result at the original task path. The independent data group, synchronous commit boundary and automatic reassignment passed the MySQL-to-PostgreSQL acceptance scenarios on one Docker host. [H2 consistent backups](https://h2database.github.io/html/commands.html#backup)

For periodic replication, use `ratis-data-follow replica.yml task.yml 30`, where the final argument is the interval in seconds. The publisher retains unconfirmed archives and their request in the private task volume and can resume uploading after a restart. Use `ratis-data-run replica.yml task.yml` for synchronous durability before destination commits. A controller-managed task uses `dataReplicaProfile` in its platform file and `journal.replicateLocalJournal: true` in its V1 task file. Workers read the data group key from a dedicated environment variable.

With task journal replication enabled, the complete task configuration is committed to the Ratis control group in encrypted form. When its owner is offline and the control quorum remains available, an authorized administrator can export an encrypted backup with an independent key through another console entry. Export is bound to the original owner and task revision. Pending commands must settle before export.

When the owner control state and task configuration survive, managed startup restores a missing local H2 journal from the committed task data archive. An existing local journal is used in place. A fixed-owner Worker rejects a data group task already enrolled with a standalone supervisor writer lease.

For automatic recovery after losing both the execution node and volume, run `ratis-data-supervise replica.yml task.yml` on two executors. Both task profiles share the logical task, source, targets and mappings. Give each executor its own `nodeId` and persistent `journal.path`. The data majority elects the writer. A standby restores the last committed archive after taking the lease, then fences target writes with the new journal epoch. Stop any previous regular Worker and periodic publisher for this task first. The automatic profile applies to targets with native transactional receipts. Keep a separate backup of the data-group key, TLS configuration and volumes.

## Run reliability and capacity qualification

Pin the candidate artifact on an isolated Docker host. The harness starts three controllers, MySQL 8.4 and PostgreSQL 17. Each cycle stops one voter, writes 20 transactions and verifies delivery. It then removes quorum, waits for the Worker to stop, writes another batch and checks that the target position stays fixed. After restoring quorum, the fixture checks the original command receipt and delivery of every retained transaction.

```bash
python3 tests/ratis-worker-recovery.py --artifact frozen.jar --soak-seconds 3600 \
  --soak-report new-report.jsonl --runtime-memory 4g --runtime-processors 2 \
  --controller-heap 512 --worker-heap 192
```

The qualification runs for at least one hour and requires P95 control recovery of 30 seconds or less. Archive each cycle’s recovery time, batch rate and resource samples, plus the elapsed time and tail-latency summary. The operator tests longer runs and independent physical failure domains separately. [Acceptance summary](acceptance.en.md#independent-one-hour-rt-09-qualification)

The capacity sample used an Apple M1 Pro Docker host with 10 CPUs and about 15.6 GiB allocated to its VM. The MySQL 8.4 to PostgreSQL 17 task ran three batches of 50 one-row commits. The measured rate includes source submission through target confirmation.

| Shared controller and Worker container memory limit | CPUs visible per controller JVM | Controller / Worker heap | Median of three batches | Observed batch range |
| --- | --- | --- | --- | --- |
| 2 GiB | 2 | 256 / 128 MiB | 13.19 transactions/s | 7.21–16.68 transactions/s |
| 4 GiB | 4 | 384 / 256 MiB | 15.60 transactions/s | 5.99–25.97 transactions/s |

Reproduce with `tests/ratis-worker-recovery.py --capacity-report <report.json>` and supply `--runtime-memory`, `--runtime-processors`, `--controller-heap`, and `--worker-heap`. These measurements describe one pipeline and single-row transactions on this host. Use the same measurement boundary for large snapshots, concurrent tasks, and independent storage.

## Control task execution across the cluster

Open **Nodes** from any available Ratis console as an administrator. **Pause tasks on this node** withdraws execution authority from managed Workers on the selected node. Other nodes continue their own tasks. You can also pause a single registered task in a node's task list. The command checks the current owner and task revision. A cluster-wide administrator can **Stop all tasks**. The hold also applies to offline nodes when they return. **Release cluster stop** preserves individual node holds and each task's own paused or stopped state.

The operation receipt confirms that Ratis committed the policy. The node status shows whether its Workers are still exiting or have exited. A disconnected node loses execution authority when it learns the new policy or its existing lease expires. A deliberate node pause keeps task ownership in place for resumption on that node. These controls apply to console-managed Workers. Upgrade all existing members to a release that supports this policy before using the cluster execution holds.

## Voting members and fault tolerance

| Ratis voting members | Online votes required to commit | Voting members that can be unavailable |
| --- | --- | --- |
| 1 | 1 | 0 |
| 2 | 2 | 0 |
| 3 | 2 | 1 |
| 4 | 3 | 1 |
| 5 | 3 | 2 |

Without quorum, the cluster refuses control writes and managed execution stops as its leases expire. When quorum returns, the original policy and receipts are available. To keep control of two execution nodes after losing one, deploy two execution members plus one voting-only member. To keep control of three execution nodes after losing two, use three execution members plus two voting-only members. Four or five execution nodes need three or four additional voting-only members respectively to keep quorum with one execution node, provided all additional members remain available. [Raft paper](https://raft.github.io/raft.pdf)

On Linux, Docker, and manual Kubernetes deployments, set the same `cluster.ratis.voterOnlyNodes: [voter-c]` on all members. In Helm set `ratis.voterOnlyOrdinals`. For example, `--set 'ratis.voterOnlyOrdinals={2}'` makes Pod ordinal 2 a voting-only member in a three-member cluster. That member votes, persists the control log, and can serve the console with zero task capacity. Give each voting member independent persistent storage, and spread the required votes across the deployment's failure domains.

## Automatic failover of console-managed tasks

This profile supports MySQL → PostgreSQL snapshots and CDC. Configure all eligible executors in the same Ratis control group with routed task commands and point their `dataReplicaProfile` to the same data group. Candidates need the task's source and destination credentials and network access. A voting-only control member can provide console access and a vote.

Choose a local persistent journal and enable **Automatic task failover** in the task wizard or declare the same options in V1 YAML.

```yaml
journal:
  mode: LOCAL
  replicateLocalJournal: true
  automaticFailover: true
```

Automatic takeover becomes available after the first committed archive. When the owner lease expires, the cluster checks the desired state, holds, available capacity, and the replicated journal before committing a candidate placement. The candidate restores the configuration and original position. The data writer lease and destination writer epoch fence delivery. The new owner and shared audit are available from any console. Automatic takeover waits during manual holds, pending task commands, exhausted capacity, or loss of either quorum.

## Acceptance sequence for console-managed automatic failover

1. Enable automatic failover for tasks enrolled with a replicated journal, recoverable configuration, and native writer receipts. Persist encrypted recovery material with the configuration revision, retain key and credential references, and have the candidate verify the fingerprint and dependent services. Fixed-owner tasks resume when their original volume returns.
2. After the former executor lease expires, use one control-quorum commit to check ownership, desired state, execution policy, and candidate capacity before reserving one candidate. A cluster stop, a deliberate hold on the former node, or a task paused or stopped by its operator prevents automatic transfer. Resume the same durable reservation after candidate failures and retries.
3. The candidate acquires the task-data quorum writer lease and restores the last committed journal and snapshot. Transfer ownership and start delivery after establishing a new destination writer epoch and fencing the former writer. Persist configuration and recovery results on the candidate before publishing completion. If either quorum disappears, retain progress and suspend writes.
4. Verify with real databases that one remaining executor plus the required voting-only members can take over, that the former executor and volume can be lost, that a candidate can fail during takeover, and that a returning owner or concurrent administrative hold cannot cause duplicate delivery. Compare native receipts, journal generations, and continuous sequences.
