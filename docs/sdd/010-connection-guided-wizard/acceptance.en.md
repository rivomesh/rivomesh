# Connection-guided synchronization tasks

| ID | Acceptance | Status |
|---|---|---|
| AC-WG-01 | Select a product before its destination connection, generate stable identifiers and reset only the changed destination draft. | DONE |
| AC-WG-02 | Database connections show the observed version and can declare a source version policy. The task wizard reuses the saved version information. | DONE |
| AC-WG-03 | Search and select the synchronization scope, choose mappings from the destination catalog and review applicable structure checks before saving. | DONE |
| AC-WG-04 | Show supported resource selection, consumer identity, start positions and preflight by messaging product, with manual entry available. | DONE |
| AC-WG-05 | Show scope errors at the source step and clear them on correction. Maintain bound source, target and messaging credentials on the Connections page. | DONE |
| AC-WG-06 | Show the destination table policy, optional runtime settings and a readable review. Preview and creation use the same configuration. | DONE |
| AC-WG-07 | Show verified, blocked and pending checks by source and destination with evidence. | DONE |
| AC-WG-08 | Run preflight on the selected Ratis executor, identify that executor and report routing failures. | DONE |
| AC-WG-09 | Show persisted source scope, destinations, modes and start positions. | DONE |
| AC-WG-10 | Compare pinned and current connection revisions and provide a direct path to binding review. | DONE |

## Verification

- WG-01 · Browser checks covered product-before-connection layout, generated IDs, real API creation and independent destination drafts.
- WG-02 · On MySQL 8.4.13 the API saved the source version policy and reported the native server version after connection testing. The wizard reused the saved policy.
- WG-03 · UI tests selected tables across pages and populated an existing destination schema. The native MySQL snapshot and mixed transaction synchronized only the checked table. PostgreSQL rejected publication mismatches without advancing replication slots during preview.
- WG-04 · Native Redis 7.4.2 preflight read a selected stream without creating a group and reported the destination connection failure. Discovery uses the enabled Kafka, Redis and NATS catalogs. Other messaging profiles use manual entry and resource-specific preflight.

Artifact `7ba970623b768459d4a91628a11b0158e305cacce8d73bf81b01502ba1a114a1` is running in the development container. Health, connection bindings and checkpoints passed comparison for both existing tasks.

## Wizard feedback and configuration editor

- WG-05 · Chrome covered clearing the scope error after switching to an entire database, and hiding account inputs in the editor after creating a task with saved connections. Component tests also covered Oracle CDB/PDB credentials and messaging tokens.
- WG-06 · Browser regression verified runtime settings in the draft and persisted configuration, with a readable review shown by default. On the deployed container, WebKit 26.6 checked the existing MySQL to PostgreSQL task, source scope correction, narrow layout and runtime preview. The WebKit flow used a draft only.
- All 308 UI tests and 23 packaged Chrome checks passed. The development container runs `5367504cc470f066aeb761c970567209e4c7e6334c5244d98687b170b4589b9a` and passed health, binding and checkpoint comparisons for both existing tasks.

## Task preflight and connection revisions

- WG-07 · UI tests covered verified, blocked, and pending checks. Native Redis 7.4.2 preflight verified a stream without creating a consumer group and reported the failed PostgreSQL destination connection.
- WG-08 · A three-node Ratis HTTP test sent a draft from a controller-only entry to a selected executor. It covered unauthorized access, rejection of a voter-only executor, and the local sample marker for automatic placement.
- WG-09 · Packaged Chrome opened the saved configuration summary and verified source, destination and mappings. Editing an advanced draft and refreshing translations kept the summary on the saved revision.
- WG-10 · Chrome opened pinned connection revisions from task details. UI tests compared revisions, blocked binding changes for running tasks, and verified that review for a stopped task requires a separate save.
- This round passed 10 targeted Java tests, 309 UI tests, 24 packaged Chrome checks, and native Redis preflight.
- Updated the development container to `0534cee86b9602f08bc1c6fe5574fe0b3952d78f24fce9530da0bf1bd4fcb48e`. Health, bindings and checkpoints passed comparison for both existing tasks. WebKit 26.6 verified the saved task summary, pinned revisions, draft preflight and narrow layout against the development container.
