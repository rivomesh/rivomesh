# Acceptance matrix

RM-SDD-003 · v0.1 · ff82b84

| Acceptance | Pass criteria | Current state |
|---|---|---|
| AC-RT-01 | Use JDK 21, private node directories and embedded H2. Verify commit ordering, the atomic applied index, validated snapshot installation, replay, three-node election and write refusal without a majority. | DONE |
| AC-RT-02 | Read one node directory through multiple endpoints. Preserve registration epochs, stale observations, deadlines and capacity. Verify that a disconnected Worker cannot regain ownership after transfer. | DONE |
| AC-RT-03 | Use atomic commands for task revisions, placement, receipts, recovery authorization and audit. Preserve request IDs and the task, source and sink protocols. Verify reply loss, concurrent mutations, recovery and stale-writer fencing. | DONE |
| AC-RT-04 | Claim a new cluster with a one-time credential and atomically create its initial admin. Verify cross-endpoint login, revocation, permissions, OIDC configuration, secret rotation, status and offline recovery. | DONE |
| AC-RT-05 | Approve one-time invitations in the console and verify node and cluster identities. Catch up before changing voters. Test 1→3, 3→5, 5→3, two and four nodes, retries and removal. | DONE |
| AC-RT-06 | Use one protocol for standalone and clustered deployments. On Kubernetes verify per-node volumes, stable addresses, Helm, native manifests, rolling updates, ordered scale-down and original-volume recovery. | DONE |
| AC-RT-07 | Inventory public settings and provide editing or validated import, preflight, publishing, applied status and authorization audit. Cover existing connectors, journal quotas, recovery, credentials, nodes and backups. | DONE |
| AC-RT-08 | Verify coordinated configuration and key backups, stale or corrupt snapshot refusal, original-volume relocation and encrypted import. Keep task H2 and optional external journals and show safe recovery actions after volume loss. | DONE |
| AC-RT-09 | Run at least 72 hours with fault injection on published hardware. Verify zero loss of confirmed control commits, continuous offsets and target receipts, P95 control recovery within 30 seconds with a majority, throughput, tail latency and resource peaks. | PARTIAL |
| AC-RT-10 | Enable this profile when permanent loss of the owner and its volume requires automatic recovery. Replicate snapshots and CDC payloads independently and verify durable publication, fencing and original-position recovery. | DONE |

The November 23 local fault run completed 177 cycles and verified 7,081 PostgreSQL target rows at transaction sequence 7,080. Cycle 178 recovered its control receipt. The Worker then stopped on H2 SQLSTATE `23505` while appending to the local journal. Task status recorded `GAP_PROGRESS_CHECKPOINT_INVALID`, and the target failed to catch up. The 72-hour qualification requires a rerun after the journal fix.

The diagnostic rerun reported an unavailable control store before cycle 24. The next run ended with both the journal and target at sequence 60, the final transaction processed with a majority. The harness now captures the baseline after the Worker stops and checks that transactions created in the minority interval leave that target receipt unchanged. A new run uses a pinned application artifact and harness.

[Verification record](../../verification/ratis-control.json)
