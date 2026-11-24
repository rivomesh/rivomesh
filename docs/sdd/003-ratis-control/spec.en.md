# Ratis control cluster and console operations

RM-SDD-003 · v0.1 · ff82b84

Ratis replicates control commands and snapshots. Each controller maintains its private embedded H2 projection. Agents keep task-scoped H2 journals and independent directories. Source offsets advance after durable journal writes. Claim and join use protected credentials. Day-to-day configuration uses the console. The recommended production topology has three voting controllers.

- **RT-01 · Ratis and local state machine**. Use JDK 21, private node directories and embedded H2. Verify commit ordering, the atomic applied index, validated snapshot installation, replay, three-node election and write refusal without a majority.
- **RT-02 · Node directory, leases and execution fencing**. Read one node directory through multiple endpoints. Preserve registration epochs, stale observations, deadlines and capacity. Verify that a disconnected Worker cannot regain ownership after transfer.
- **RT-03 · Shared tasks and recovery command migration**. Use atomic commands for task revisions, placement, receipts, recovery authorization and audit. Preserve request IDs and the task, source and sink protocols. Verify reply loss, concurrent mutations, recovery and stale-writer fencing.
- **RT-04 · First claim, shared accounts and OIDC**. Claim a new cluster with a one-time credential and atomically create its initial admin. Verify cross-endpoint login, revocation, permissions, OIDC configuration, secret rotation, status and offline recovery.
- **RT-05 · Authenticated joining and dynamic membership**. Approve one-time invitations in the console and verify node and cluster identities. Catch up before changing voters. Test 1→3, 3→5, 5→3, two and four nodes, retries and removal.
- **RT-06 · Linux, Docker, Helm and native StatefulSet**. Use one protocol for standalone and clustered deployments. On Kubernetes verify per-node volumes, stable addresses, Helm, native manifests, rolling updates, ordered scale-down and original-volume recovery.
- **RT-07 · Console coverage for every operational setting**. Inventory public settings and provide editing or validated import, preflight, publishing, applied status and authorization audit. Cover existing connectors, journal quotas, recovery, credentials, nodes and backups.
- **RT-08 · Backup, recovery and persistent-volume boundaries**. Verify coordinated configuration and key backups, stale or corrupt snapshot refusal, original-volume relocation and encrypted import. Keep task H2 and optional external journals and show safe recovery actions after volume loss.
- **RT-09 · Reliability and capacity qualification**. Run at least 72 hours with fault injection on published hardware. Verify zero loss of confirmed control commits, continuous offsets and target receipts, P95 control recovery within 30 seconds with a majority, throughput, tail latency and resource peaks.
- **RT-10 · Optional embedded data journal replication**. Enable this profile when permanent loss of the owner and its volume requires automatic recovery. Replicate snapshots and CDC payloads independently and verify durable publication, fencing and original-position recovery.
