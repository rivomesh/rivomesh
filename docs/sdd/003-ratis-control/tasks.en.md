# Implementation tasks

RM-SDD-003 · v0.1 · ff82b84

- [x] T-RT-01 · Ratis and local state machine · [AC-RT-01](acceptance.en.md)
- [x] T-RT-02 · Node directory, leases and execution fencing · [AC-RT-02](acceptance.en.md)
- [x] T-RT-03 · Shared tasks and recovery command migration · [AC-RT-03](acceptance.en.md)
- [x] T-RT-04 · First claim, shared accounts and OIDC · [AC-RT-04](acceptance.en.md)
- [x] T-RT-05 · Authenticated joining and dynamic membership · [AC-RT-05](acceptance.en.md)
- [x] T-RT-06 · Linux, Docker, Helm and native StatefulSet · [AC-RT-06](acceptance.en.md)
- [x] T-RT-07 · Console coverage for every operational setting · [AC-RT-07](acceptance.en.md)
- [x] T-RT-08 · Backup, recovery and persistent-volume boundaries · [AC-RT-08](acceptance.en.md)
- [x] T-RT-09 · Reliability and capacity qualification · [AC-RT-09](acceptance.en.md)
- [x] T-RT-10 · Optional embedded data journal replication · [AC-RT-10](acceptance.en.md)
- [x] T-RT-11 · Cluster execution controls and voting-only members · [AC-RT-11](acceptance.en.md)
- [x] T-RT-12 · Automatic failover of console-managed tasks · [AC-RT-12](acceptance.en.md)


T-RT-02 covers the verified shared node directory, cross-endpoint reads, stale observations after process exit and registration epochs.

  - [x] Gate local Worker startup on confirmed registration. Stop on majority loss when the lease expires, then resume on the original directory after the old process exits.
  - [x] Atomically bind a task ID to a node and its original control directory in Ratis. Refuse duplicate starts and requests with an obsolete node registration.
  - [x] Cross-node task ownership transfer, journal freeze and destination writer fencing. Verified with three Ratis peers and the MySQL to PostgreSQL profile.


T-RT-03

- [x] Persist commands and share receipts across endpoints. Give a committed STOP precedence over Worker startup when the owner returns.
- [x] Route configuration changes and history restores through the encrypted command queue. Keep the task YAML, revision checks and existing secret-reference behavior.
- [x] Read the most recently published redacted configuration across endpoints, including its owner, observation time and revision. It remains readable while the owner is offline.
- [x] Page through the shared catalog of registered tasks once per authoritative assignment. Recover the latest receipt through any entry after a console refresh.
- [x] A node with a missing or mismatched command key stays unready. The correct configuration recovers its queued commands and task state.
- [x] Commit task ownership and logical resource reservations together. Reject cross-node MySQL `serverId` and business namespace conflicts. Snapshot recovery retains reservations.
- [x] Select an execution node, submit and replay creation through different endpoints. After the owner fails before import, restart to finish creation in the stopped state.
- [x] Run preflight, paginated configuration history and restore review on the owner through any endpoint.
- [x] Commit audit events with shared task admission, acceptance and completion. Administrators can export a fixed audit window and its hash chain across endpoints.
- [x] Verify a cross-endpoint pause, failed transaction review, explicit skip and continuation for MySQL to PostgreSQL. Commit the encrypted failure summary with the successful review and read it while the owner is offline.
- [x] Read historical recovery receipts through any endpoint under the original owner and task scope. Verify review and skip receipts in MySQL to PostgreSQL after the owner goes offline.
- [x] Mirror login, account and access-denial audit events with their original node, sequence and hash. A login event committed on a minority node is mirrored once after restart and quorum recovery.
- [x] Restore a stopped data volume from its retained backup onto a separate volume while preserving the data-directory identity. Read and compare the original raw failure rows through another endpoint.
- [x] Verify Kafka predecessor commits through Ratis against native broker receipts from two endpoints. Verify replay, lookup after the owner goes offline, and refusal of proof for a partial publication.
- [x] Preview a Kafka recovery notice across endpoints using the pinned configuration version, native topic identity and failure digest. Verify equal results and partial-publication refusal while the dedicated control topic remains empty.
- [x] Request cancellation of an active validation through another endpoint, with separate receipts for validation and cancellation. Refuse conflicting ordinary task operations.
- [x] Verify Kafka physical receipts across entries with a signed task revision, Worker projection and node lease. Exercise replacement topics, obsolete revisions and forbidden access.
- [x] Enroll a new task with pinned native topic IDs from its first Kafka send. Retain the original configuration, journal generation and physical receipt through an owner restart.
- [x] Record approval, sender preflight and dispatch under Ratis fixed-topic ownership. Three Kafka brokers verify alias exclusion, refusal after same-name topic replacement and single completion after a journal rollback and owner restart.

T-RT-04

- [x] Encrypt shared browser sessions for configured accounts. Verify cross-endpoint refresh, validity after a controller restart and quorum recovery, and rejection of the original session after logout through another entry.
- [x] Retain authorization scope and CSRF across entries. Refuse a browser session when quorum cannot confirm it.
- [x] A concurrent claim through two entries creates one administrator. Verify shared password login, authorization changes, session revocation and restart recovery in three containers.
- [x] Configure OIDC in Accounts and read the applied revision. Verify cross-entry PKCE, signature verification, secret rotation, back-channel logout and rejection of stale callbacks with a separate HTTPS provider fixture.
- [x] Verify one-time local account recovery, refusal while the local directory is locked, invalidation of the old credentials and sessions, and the shared recovery audit.

T-RT-05

- [x] Use a preconfigured membership with separate mutual-TLS peer certificates on Linux and Docker. In three containers, refuse unauthenticated transport, report consistent membership through all entries, preserve quorum during one outage and recover the original local state.
- [x] Approve a one-time candidate pairing in the console. Verify the certificate, node ID, address and cluster, then let Ratis catch up before committing a vote change.
- [x] Exercise 1→2→3→4→5→4→3 across five containers. Verify wrong-credential refusal, request replay, revoked certificates and continued operation after loss of one of three voters.

T-RT-06

- [x] Use the same fixed-member application on Linux, Docker and Kubernetes. Verified three Docker members with separate addresses and state directories.
- [x] Deploy a three-member group from the native manifest with private PVCs and preserve the original owner identity after replacing a Pod.
- [x] Deploy 1, 2, 3 and 4 members through Helm and check separate PVCs and quorum disruption budgets. Apply a configuration update one Pod at a time and retain all original volumes.
- [x] Verify 1→2→3→2 with Helm and kubectl manifests. Commit membership removal before scaling the StatefulSet, and retain the PVC identities and the removed claim. Roll three voters between distinct application versions and verify the original command receipt across entries.

T-RT-07

- [x] Review, publish and verify a selected node’s effective capacity across entries. The destination stages the revision on its private volume and reports actual values after restart. The cluster records the publication and its replay receipt.
- [x] Import YAML/JSON into an existing task using revision-bound validation and publication, with migration checks and reviewed configuration differences.
- [x] Inspect the loaded command-key and certificate fingerprints. Validate candidate keys, certificate, issuing CA, advertised host, and key pair. Reject backup when mounted certificate material differs from the loaded identity.
- [x] Review full YAML or JSON startup profiles, publish against the expected revisions, and verify the exact applied fingerprint and cluster audit from another entry after restarting the target.

T-RT-08

- [x] Restore stopped state from a retained backup to a separate volume with task ownership and original evidence intact. Compare raw failure rows through another endpoint.
- [x] The local state machine rejects corrupt snapshots and older snapshots below its durable recovery boundary.
- [x] Download, preview and restore an encrypted task configuration in the console. Verify task and revision binding, wrong-key rejection and credential retention through different entries.
- [x] Export the node configuration, command key, TLS files and approved Worker credentials from any entry. Verify through a second entry, restore to a replacement volume and resume CDC. Offer recovery steps for unavailable owners from the task catalog.

T-RT-09

- [x] Run a short fault cycle that continues with one voter down, stops writes after quorum loss and verifies the original receipt, source rows and continuous target positions after recovery.
- [x] Sample fixed-batch delivery, control recovery latency and container resources on a pinned build.
- [x] Verify three batches of 50 single-row transactions and exact PostgreSQL receipts on each of two native Docker resource profiles.
- [x] After reducing idle majority reads, passed a 15-minute fault run with 21 receipt-preserving cycles and control recovery P95 of 14.84 seconds.
- [x] Verify recovery of a majority-confirmed registration after its reply is lost. Record the failed phase and last application and transport errors within the existing soak deadline.
- [x] Independently verify one continuous hour of fault injection, original control commits, contiguous target offsets, tail latency and peak resources. Archive all 95 cycles and the summary. [Acceptance evidence](../../verification/ratis-control-first-hour.json)

T-RT-10

- [x] Replicate encrypted H2 task archives in a separate Ratis data group. Read the committed archive with every control voter stopped and one data voter offline. Verify the original generation and capture position, reject an incorrect key, and resume MySQL to PostgreSQL on the replacement journal.
- [x] Verify online archiving and synchronous durability before source confirmation and target delivery. Target progression waits for the data majority and resumes from the retained position.
- [x] Force the original Worker to exit and make its journal volume unavailable. The standby takes the lease and recovers the latest committed archive in the original generation. The resumed owner retains the target fence when the former node returns.

T-RT-12 checkpoints

- [x] Automatically restore a missing local journal from the task-data quorum and resume at its original position when the owner's configuration and control state survive.
- [x] After controller termination, the old Worker exits when its controller pipe closes.
- [x] Commit encrypted recovery configuration for replicated tasks. Verify audited backup, authorization, revision checks, and restore validation through a surviving entry.
- [x] Select another executor and durably transfer ownership, recoverable configuration, and target writer authority. Verify concurrent holds, capacity, returning owners, and candidate failures.
