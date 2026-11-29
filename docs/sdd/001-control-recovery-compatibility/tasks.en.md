# SDD task backlog

RM-SDD-001 · 2026-11-17

All 48 requirements have accepted profiles. See the verification baseline for each artifact and scope. [Verification baseline](../../verification/README.md)

## Unified cluster control

- [x] T-CP-01 · Global node registry and state · P0 · Depends on: none
  Deliver: With two nodes,any console shows the same IDs,roles,versions/JDK/architecture,capacity,heartbeat age and ownership;stale/unreachable nodes are explicitly marked.
  Acceptance: AC-CP-01
- [x] T-CP-02 · Global task/configuration authority · P0 · Depends on: CP-01
  Deliver: A task created/edited through A appears at B with the same global revision;IDs are unique within a cluster;independent sources remain isolated and standalone mode remains usable.
  Acceptance: AC-CP-02
- [x] T-CP-03 · Durable cross-node command routing · P0 · Depends on: CP-02
  Deliver: Any entry controls tasks on B;typed commands cover create/check/lifecycle/retry/validation/repair and carry request ID,revision and owner generation;duplicate delivery is idempotent and acceptance is distinct from execution.
  Acceptance: AC-CP-03
- [x] T-CP-04 · Failover,fencing and placement · P0 · Depends on: CP-03, JV-01, LG-05
  Deliver: Power loss,partition and stale-node return never permit dual writers;unconfirmed stops remain unknown/fenced;placement respects JDK,adapter,storage reachability and quotas;drain/move preserves progress.
  Acceptance: AC-CP-04
  - [x] Same-store ownership transfer, native target fencing and candidate continuation to both original SQL targets.
  - [x] Durable handoff blockers in the console and reapproval after an authorization change.
  - [x] The candidate revalidates both receipts and completes an approved drained same-store handoff after the accepting Controller exits.
  - [x] Both entries expose unknown task state after an Agent SIGKILL. Restart from its original directory preserves queued STOP, backlog and former lease fencing.
  - [x] An asymmetric same-store partition fences the former Worker. The original process reconnects, completes queued STOP and explicitly restarts with both former generations rejected.
  - [x] An in-flight target row lock rolls back after fencing. Explicit resume fills the PostgreSQL delivery once and preserves the MySQL receipt.
  - [x] Both SQL targets pass committed-but-unacknowledged recovery with the original Agent and PostgreSQL journal, 15 native checks per case.
  - [x] The offline handoff dialog reports historical cut, reports and receipt custody, plus missing freeze and archive evidence.
  - [x] The same-store closed-receipt profile durably freezes the original writer through Agent termination and restart. Explicit cancellation keeps the original owner and STOPPED state.
  - [x] An already frozen, same-store closed-receipt task transfers offline and resumes both original SQL snapshots after separate fencing and start. The old directory cannot reclaim ownership.
  - [x] Bounded AUTO placement verifies Java, bundled SQL components and native PostgreSQL journal connectivity before assigning an owner. Both Controller entries replay the accepted placement.
  - [x] PostgreSQL 17.12 passes the same AUTO profile. Unreachable candidates create no task. The logical slot is created only at explicit START and serves both SQL snapshots and CDC.
  - [x] Verified independent MySQL journal placement and partition recovery. Both source profiles preserve ownership through unsealed Agent loss and resume from the original directory. Same-store drained moves retain progress. Positive cross-store transfer remains LG-05.
- [x] T-CP-05 · Shared authorization,audit and secret references · P0 · Depends on: CP-02
  Deliver: Revocation at A is enforced at B;remote actions correlate by request/task/node/plan;secrets are not returned to UI and agents receive only authorized task references.
  Acceptance: AC-CP-05
- [x] T-CP-06 · Cluster logs,metrics and diagnostics · P1 · Depends on: CP-01, CP-03, CP-05
  Deliver: UI filters node/task/destination status,lag,backlog,logs and errors with observation timestamps and bounded redacted log access.
  Acceptance: AC-CP-06
- [x] T-CP-07 · Control-plane HA and worker independence · P0 · Depends on: CP-03, CP-05, SE-04
  Deliver: Another entry survives controller failure;accepted commands recover;existing workers continue safely under documented policy;replica count/shared files alone are insufficient.
  Acceptance: AC-CP-07
## Persistent login

- [x] T-SE-01 · Session survives page reload · P0 · Depends on: none
  Deliver: Reload/reopening the site restores an unexpired session and permissions without reentering the token;expired sessions return to login without unintended actions.
  Acceptance: AC-SE-01
- [x] T-SE-02 · Session expiry,logout and revocation · P0 · Depends on: SE-01
  Deliver: Idle/absolute expiry is configurable;logout,disable,rotation and revocation invalidate sessions as specified;tabs agree;remembering across browser closure is a separate configurable policy.
  Acceptance: AC-SE-02
- [x] T-SE-03 · Secure session transport and CSRF protection · P0 · Depends on: SE-01
  Deliver: No readable long-lived browser credential;protected cookie/equivalent transport,HTTPS and HttpOnly/SameSite policy are verified;cookie-authenticated mutations enforce CSRF/Origin checks;session IDs never enter URLs/logs.
  Acceptance: AC-SE-03
- [x] T-SE-04 · Session continuity across controllers · P0 · Depends on: SE-02, SE-03, CP-01
  Deliver: Login at A remains valid at B;controller restart/failover follows expiry/recovery policy;revocation propagates as specified without relying on sticky sessions to hide missing state.
  Acceptance: AC-SE-04
- [x] T-SE-05 · CLI/API compatibility and identity conflicts · P1 · Depends on: SE-03, CP-05
  Deliver: Existing API tokens work;conflicting cookie/header identities follow explicit rules;restoration rechecks grants and late responses cannot revive logout;messages are bilingual.
  Acceptance: AC-SE-05
## Manual recovery,skip and corrective data

Implementation contract: [failed transactions](design-failed-transactions.en.md). Read-only inspection is not an execution credential;native receipts,gaps and format upgrades precede skip operations.

- [x] T-RC-01 · Phase-aware fault classification · P0 · Depends on: none
  Deliver: Distinguish source/read,decode,DDL/normalization,apply,ack and journal failures;UI offers only valid retry/compensation/skip/gap-recovery actions for that stage.
  Acceptance: AC-RC-01
- [x] T-RC-02 · Failed-transaction inspection and evidence retention · P0 · Depends on: RC-01, CP-05
  Deliver: Show source/transaction identity,event range,affected objects/destinations,raw/normalized hashes,before/after-image availability and checkpoints;bounded raw access is authorized and evidence is retained before action.
  Acceptance: AC-RC-02
- [x] T-RC-03 · Skip a complete destination transaction · P0 · Depends on: RC-02, RC-05, RC-08
  Deliver: For a known next failed transaction,ADMIN reviews destination scope/reason;cross-table events are not split;native SKIP receipt and safe progress commit locally and crash replay never skips another transaction.
  Acceptance: AC-RC-03
  Accepted:[bounded RC-03 profile](../../verification/README.md);other products/full matrices stay open.
- [x] T-RC-04 · Controlled capture/decode gap recovery · P0 · Depends on: RC-01, RC-02, RC-08, SO-01
  Deliver: Provide a separate verified transaction/source-range quarantine/exclusion plan affecting all relevant subscriptions with original logs retained;unprovable boundaries are refused with log recovery,valid source or rebaseline alternatives;never fabricate successful application.
  Acceptance: AC-RC-04
- [x] T-RC-05 · Uncertain commit and checkpoint reconciliation · P0 · Depends on: RC-02
  Deliver: If commit leads ACK,verify content and recover acknowledgment instead of compensating or declaring an unapplied skip;identity,generation,epoch,error/config/hash/checkpoint mismatches refuse action.
  Acceptance: AC-RC-05
  Accepted:protocol6 cross-entry ADMIN confirmation,native comparison,whole-task pause/fencing,atomic ACK/receipt,and retry under the [bounded profile](../../verification/README.md). Skip,compensation and gaps remain separate requirements.
- [x] T-RC-06 · Failed-transaction before-image compensation · P0 · Depends on: RC-02, RC-05
  Deliver: Reconstruct initial affected identity state across repeated keys,PK moves,insert/delete chains,keyless occurrences,JSON/generated values;modify only reviewed scope;commit compensation/receipt atomically without rewriting the source transaction/GTID.
  Acceptance: AC-RC-06
- [x] T-RC-07 · Guided manual corrective data entry · P0 · Depends on: RC-02, RC-05, RC-06
  Deliver: UI offers typed insert/update/delete and import preview;precision,NULL,keys and occurrence IDs are validated;review before/after scope/counts;refuse drift and unsafe keyless bulk edits;no implicit source writes or dependency bypass.
  Acceptance: AC-RC-07
- [x] T-RC-08 · Consistency-gap ledger and honest watermarks · P0 · Depends on: RC-02
  Deliver: Track skipped transactions/ranges,destinations,reason,actor,hashes and original evidence;separate applied progress,safe coverage and running-with-gaps;only verification evidence closes a gap and accepted loss is not equality.
  Acceptance: AC-RC-08
  Accepted first SQL profile:verification,cross-entry commands,cancellation and honest progress;see [design](design-gap-verification.en.md) and [verification](../../verification/README.md). Other target protocols remain RC-10.
- [x] T-RC-09 · Durable distributed recovery jobs · P0 · Depends on: CP-03, RC-03, RC-06, RC-07
  Deliver: Remote plans,approval,cancellation,receipts and evidence locations are traceable;controller/agent kill recovers the same request with idempotent commits/rollback;skip is not cutover approval.
  Acceptance: AC-RC-09
- [x] T-RC-10 · Destination-specific recovery and retention · P1 · Depends on: RC-08, LG-03, LG-04
  Deliver: Declare recovery capability per adapter;SQL uses local transactions,analytical/queue adapters verified receipts/gap notifications;other subscriptions are not silently skipped and unresolved evidence is retained with backpressure/alerts.
  Acceptance: AC-RC-10
  - [x] Verified broker-native permissions for an independent Kafka notice writer identity.
  - [x] The bounded active and restorable catalog verifies present physical topic identity under current Agent credential grants.
  - [x] Both entries can verify and replay a durable blocked approval, with the exact scope, authorization and audit anchor. Topic and consumer offsets remain at the original values.
  - [x] Native Kafka records a signed Topic receipt, Agent membership and journal UTC for the first new COMMIT with PostgreSQL, MySQL and H2 journals.
  - [x] Two entries verify the same signed receipt against real TLS/SCRAM Kafka and report missing evidence for a replacement Topic UUID.
  - [x] Native MySQL to two Kafka targets verifies first-send UNKNOWN, subscription isolation, restart and fencing after the old Worker loses admission.
  - [x] Both entries report the separate prerequisite for Produce addressed to the approved physical Topic UUID. Three native brokers verify same-name Topic replacement and stale configuration refusal. Offsets and both ACKs stay unchanged.
  - [x] A standalone Kafka 4.1.2 fixture verifies a v13 transaction and readback. The broker rejects the retired UUID after same-name Topic replacement, which stays empty.
  - [x] Bundled UUID-addressed transactions pass three Kafka 4.1.2 brokers. Lost commit responses recover the original receipt, same-name replacement refuses replay, and the source transaction and both ACKs are preserved.
  - [x] Two entries verify fixed history for newly enrolled physical Kafka routes, approve one RF3 native notice, return the exact receipt, and refuse an invalid scope or replacement Topic.
  - [x] Three native Kafka brokers verify lost-response readback and interruption before commit. Retry requires Kafka's terminal abort, and both ACKs remain fixed.
  - [x] Verified native preceding receipts for all three analytical and supported messaging targets. RabbitMQ's optional stream provides proof after business ACK. H2, PostgreSQL and MySQL retention survive restart, and the real source with an external journal passes quota backpressure.
## Source compatibility

- [x] T-SO-01 · Source protocol and capability configuration · P0 · Depends on: none
  Deliver: Each task declares source type,identity,namespace and version;GTID,LSN and SCN are not interchangeable;UI/preflight follow real capabilities and reject unsupported profiles.
  Acceptance: AC-SO-01
- [x] T-SO-02 · MySQL5.7 supported profile · P1 · Depends on: SO-01
  Deliver: Pin patch/driver/log settings and verify snapshot-to-CDC,object capabilities,restart/promotion/log loss,supported DDL/recovery with explicit negative cases and independent evidence.
  Acceptance: AC-SO-02
- [x] T-SO-03 · MySQL 8.0 topology and recovery acceptance · P1 · Depends on: SO-01
  Deliver: Reverify current-release multi-database fan-out,types/generated columns,transactions,ASYNC/MGR,recovery/manual operations with explicit patch/topology scope.
  Acceptance: AC-SO-03
- [x] T-SO-04 · MySQL8.2 compatibility and acceptance · P1 · Depends on: SO-01
  Deliver: Provide reproducible8.2 environment,version/auth/status/binlog handling and a complete first sync/recovery matrix;string matching/JDBC connectivity alone is insufficient.
  Acceptance: AC-SO-04
- [x] T-SO-05 · MySQL8.4 expanded compatibility · P1 · Depends on: SO-01
  Deliver: Reverify supported current-release profiles and declare tagged/untagged GTID,anonymous events,row images,compression/partial-JSON capabilities or refusal;version labels are not blanket feature acceptance.
  Acceptance: AC-SO-05
- [x] T-SO-06 · PostgreSQL source adapter · P1 · Depends on: SO-01
  Deliver: Implement consistent snapshot/LSN handoff,slots/publications,ordering/replay,replica identity,types/DDL and recovery;verify WAL/slot loss/promotion per version;expose GUI/CLI/docs.
  Acceptance: AC-SO-06
  - [x] Native PostgreSQL to ActiveMQ Classic and Pulsar separately verifies exact persistent messages, two-schema commits, original-slot restart and continued SQL delivery during broker loss.
  - [x] Native PostgreSQL to three JetStream replicas retains the original LSN and slot through restart, leader election and recovery from quorum loss.
  - [x] Native PostgreSQL to Kafka 4.1.2 with two schemas, shared transaction identity, original-slot restart and broker outage recovery.
  - [x] Native PostgreSQL to GBase 8c PG/UTF8 with two source schemas, CDC and original WAL-slot recovery.
  - [x] Native PostgreSQL to OceanBase CE 4.3.5.6 MySQL mode with snapshot, CDC and original-slot recovery.
  - [x] Native PostgreSQL to Dameng exact values, CDC and original-slot restart.
  - [x] Native PostgreSQL to Kingbase PG mode snapshot, CDC and original-slot restart.
  - [x] Native PostgreSQL to Hive 4.0.1 snapshot, CDC and restart.
  - [x] Native PostgreSQL to Doris, including original-slot restart.
  - [x] Native PostgreSQL, ClickHouse and Redis Streams snapshot, CDC and original-slot restart.
  - [x] PostgreSQL secondary indexes, openGauss business UNIQUE downgrade and snapshot restart.
  - [x] Native PostgreSQL 17.12 qualifies all implemented destination products in their documented profiles, including Artemis and RocketMQ.
  - [x] PostgreSQL 18.7 synchronized-slot promotion preserves stored generated columns and refuses the former primary and a lost slot. PostgreSQL 17.12 and 18.7 also refuse native WAL expiry and hold the last durable LSN.
  - [x] PostgreSQL 17.12 extended NUMERIC scale and exact 65-digit and keyless delivery to two targets. A NaN transaction holds the original cut.
  - [x] REAL and DOUBLE PRECISION passed dual-target snapshots, keyless changes, original-slot restart and complete non-finite transaction refusal.
  - [x] PostgreSQL 17.12 compares PostgreSQL and MySQL at the same WAL cut. Both target receipts, report, original slot and snapshots survive an abrupt restart.
- [x] T-SO-07 · Oracle source adapter · P1 · Depends on: SO-01
  Deliver: Specify capture route,versions,privileges and driver distribution conditions;implement SCN snapshot,commit/rollback,redo/archive,DB identity/incarnation,checkpoint/replay;verify LOB,charset,PDB/RAC scope explicitly.
  Acceptance: AC-SO-07
  - [x] Oracle Free 26ai verifies two-column integer products, exact signed and NULL values, keyless duplicates, archived before/after images and the original snapshot after restart. [Evidence](../../verification/README.md#oracle-products-of-two-integer-columns)
  - [x] Oracle Free 26ai verifies a grouped sum multiplied by an integer in keyed and keyless virtual NUMBER columns, including negative values, SQL NULL and original-snapshot restart.
  - [x] Oracle instance abort and restart at the same listener preserves DBID, PDB incarnation and target snapshots and resumes archived work.
  - [x] Oracle single-PDB CDC passes all eight implemented message targets. Pulsar and Artemis separately preserve original broker positions, RAW payloads and SCN after forced restart.
  - [x] Oracle to native RocketMQ 5.5.0 retains original SCN, XID, exact RAW, queue and CommitLog offsets after Broker and Worker restart.
  - [x] Oracle to native ActiveMQ Classic KahaDB verifies original SCN, XID, RAW, JMS IDs, message bytes and original snapshots after restart.
  - [x] Native Oracle to file-backed JetStream retains SCN, XID, RAW images, snapshot IDs and stream sequences through Broker and Worker restart.
  - [x] Oracle to native GBase 8c PG/UTF8 with exact NUMBER, civil DATE, RAW, keyless multiplicity and original-SCN recovery.
  - [x] Native Oracle to OceanBase CE 4.3.5.6 MySQL mode with exact types, key moves, keyless multiplicity and original-SCN recovery.
  - [x] Native Oracle to openGauss 7.0.0-RC3 A mode with binary text keys, RAW, exact NUMBER, civil DATE and original-SCN recovery.
  - [x] Native Oracle to Hive 4.0.1 with an embedded metastore, archive CDC, original-SCN recovery and retained native receipts.
  - [x] Native Oracle to Doris 4.1.3 with exact types, key moves, keyless multiplicity and original-SCN recovery.
  - [x] Native Oracle to Dameng mode 0 with civil DATE, exact NUMBER, text and RAW key changes, and original-SCN restart.
  - [x] Native Oracle to Kingbase PG mode with civil DATE, RAW keys and original-SCN restart.
  - [x] Native Oracle to MySQL with civil DATE, RAW and text keys, and original-SCN restart.
  - [x] Native Oracle RAW and keyless recovery through ClickHouse.
  - [x] Native Oracle RAW snapshot, archive CDC and original-SCN restart to PostgreSQL and Redis Streams.
  - [x] Native Oracle fan-out to Kafka 4.1.2 and Redis Streams verifies original SCN, XID, RAW images and prior event positions.
  - [x] Native Flashback, archive replay and original-snapshot restart for bounded virtual integer multiplication and two-column sums and differences.
  - [x] Native BasicFiles and SecureFiles BLOB/CLOB archive evidence, storage-specific restricted-role preflight and independent migration instructions.
  - [x] Native archived CDC covers nested savepoints and partial rollback. Both PostgreSQL subscriptions reuse their original snapshots and SCN after process kills, and committed rows match Oracle Flashback at the same SCN.
  - [x] Native binary JSON preflight refusal, missing LogMiner images and independent JDBC Flashback diagnostics passed.
  - [x] Native AL32UTF8 and AL16UTF16 diagnostics match 40 character changes and 60 images. CHAR, NCHAR and NVARCHAR2 up to 4000 dictionary bytes passed restart on two PostgreSQL subscriptions with original SCNs and exact padding.
  - [x] Two-thread catalog coverage and native Oracle Free JDBC route failover preserve the original SCN and snapshots. [Verification](../../verification/README.md#oracle-archive-thread-coverage-and-jdbc-route-failover)
  - [x] Managed write profile preserves complete BasicFiles, SecureFiles and OSON images, including partial writes, rollback and original-SCN resume. [Verification](../../verification/README.md#oracle-local-source-acceptance-and-managed-full-images)
  - Site qualification tracks true RAC and Data Guard role changes and direct LOB/OSON decoding.
  - [x] Exact decimal virtual addition, subtraction, multiplication and grouping pass native Flashback, before/after archive, keyless multiplicity and restart checks. [Verification](../../verification/README.md#oracle-exact-decimal-virtual-columns)
## Java runtime compatibility

- [x] T-JV-01 · Temurin 21 first-release runtime · P0 · Depends on: none
  Deliver: Run the same Temurin 21 candidate on Controller, Agent and Worker with native snapshot and CDC. Record JVM version, architecture, artifact SHA, bytecode and dependency checks.
  Acceptance: AC-JV-01
- [x] T-JV-02 · Java 21 source, sink and recovery profiles · P1 · Depends on: JV-01, SO-02, SO-03, SO-04, SO-05, SO-06, SO-07
  Deliver: On Java 21 verify snapshot, CDC, restart and content for every approved source profile. Record destination drivers, messaging SDKs, TLS, JSON, keyless data, cluster and recovery cases by product.
  Acceptance: AC-JV-02
  - [x] Temurin 21 passed standalone, async GTID failover and single-primary Group Replication on all four MySQL versions. Both SQL targets caught up after an election during the snapshot in every group profile.
  - [x] Accepted the Temurin 21 source profiles, exact target client and recovery matrix, and native OceanBase and GBase 8c snapshot, CDC, restart and SQL repair.
- [x] T-JV-03 · Driver isolation,dependencies and TLS compatibility · P1 · Depends on: JV-01
  Deliver: Verify service loading,reflection/modules,auth/TLS/certificates,reconnect,precision and vendor minimum JDK;incompatible combinations are explicitly refused,not inferred from compilation.
  Acceptance: AC-JV-03
- [x] T-JV-04 · Java 21 deployment and rolling replacement · P1 · Depends on: CP-04, JV-02, JV-03, LG-08
  Deliver: Verify the Java 21 Linux, Docker and Kubernetes deployment paths. Rolling replacement preserves a management entry, commands and verified checkpoints. Document backup, restore and rollback boundaries.
  Acceptance: AC-JV-04
## Complete documentation

- [x] T-DO-01 · Bilingual traceable SDD baseline · P0 · Depends on: none
  Deliver: Each requirement has stable ID,status,gap,dependencies,priority,acceptance and task;ZH/EN IDs match and changes preserve evidence scope.
  Acceptance: AC-DO-01
- [x] T-DO-02 · Deployment and cluster operations docs · P1 · Depends on: CP-07, SE-04, JV-04, LG-05, LG-06
  Deliver: Provide runnable standalone/cluster examples for four deployment paths with stores,secrets/TLS,enrollment/drain,backup/restore/upgrades and local-storage boundaries;live K8s requires separate evidence.
  Acceptance: AC-DO-02
- [x] T-DO-03 · Recovery scenarios and FAQ · P1 · Depends on: RC-09, RC-10, SE-05
  Deliver: Each scenario states symptoms,cause,UI/API steps,positions,gaps,idempotency/undo limits across promotion,log loss,SQL/ack,node/storage,session and manual recovery.
  Acceptance: AC-DO-03
- [x] T-DO-04 · Configuration/API/compatibility and upgrade docs · P1 · Depends on: SO-01, JV-02, CP-03
  Deliver: Document configuration,grants,codes,request/command/plan versions,source coordinates,consistency and source/sink/JDK profiles with examples/evidence;schema changes update both languages.
  Acceptance: AC-DO-04
- [x] T-DO-05 · Documentation and evidence release gates · P1 · Depends on: DO-01, DO-02, DO-03, DO-04, LG-09
  Deliver: Check links,examples,APIs and bilingual coverage;completion links candidate hash/native evidence;DOM is not visual,static YAML is not live deployment,and builds are not adapter acceptance.
  Acceptance: AC-DO-05
## Preserved earlier scope

- [x] T-LG-01 · Domestic transactional database matrix · P1 · Depends on: JV-01
  Deliver: Record sync/recovery/manual capabilities by product,version,mode,distribution/index/driver/JDK;commercial distributed hardware is separately accepted,not inferred from PG protocol connectivity.
  Acceptance: AC-LG-01
  - [x] GBase 8s community image and external JDBC pass native transactions and original-store restart. GBase 8a distribution-key and OceanBase Oracle SQL models pass. [Verification](../../verification/README.md#local-vendor-images-and-sql-models)
  - [x] The native GBase 8s V8.8 SQLI adapter on Java 21 and external JDBC verifies MySQL 8.4 table creation, business UNIQUE downgrade, keyless multiplicity, database and worker restart, SQL-error rollback and original-transaction retry. [Verification](../../verification/README.md#lg-01-local-domestic-database-acceptance)
  - [x] Two native JDBC connections verify joint business/receipt commit, explicit rollback, duplicate receipt protection and reopening. The distribution model keeps the ordinary email index and composite identity correct through commit and rollback. [Verification](../../verification/README.md#gaussdb-native-receipt-atomicity-and-distribution-model-updates)
  - [x] Huawei GaussDB Developer Edition 507.0.T1 in mode B passes twelve native checks. It creates schemas and recognizes local UB-tree indexes. Target restart and loss of one of two TCP endpoints preserve the original cut. The modeled business GSI creates an ordinary native index. Both modeled identity GSIs stop before business DDL.
  - [x] A PostgreSQL 17.12 model based on Huawei’s guidance verifies the distribution key, ordinary email index and independently distributed lookup. The composite key is preserved. The ordinary lookup visits two partitions and the independently distributed lookup visits one.
  - [x] OpenGauss B mode verifies exact values, native ordered indexes, original-slot and snapshot recovery and an isolated pause for an unreviewed target UNIQUE.
  - [x] OpenGauss compatibility mode C preserves PostgreSQL snapshot and index identities through original WAL-slot recovery.
  - [x] OpenGauss PG mode preserves PostgreSQL index policy, empty strings and original-slot recovery.
  - [x] GBase 8c B19 PG/UTF8 verifies Oracle Flashback, archive CDC and original-snapshot recovery.
  - [x] GBase 8c V6 S1.3.0B19 verifies PostgreSQL exact types, key moves, keyless multiplicity and original-snapshot recovery.
  - [x] Oracle snapshot, archive CDC and original-snapshot recovery in an OceanBase MySQL-mode tenant with lowercase physical tables.
  - [x] Oracle snapshot, archived CDC and original-snapshot recovery after forced restart into openGauss A mode.
  - [x] openGauss 7.0.0-RC3 mode A verifies nonunique index mapping, business and receipt primary keys, and original-cut continuation after a target restart.
  - [x] The bilingual matrix records native mode, index and distribution constraints, original-transaction retry, and controlled skip and compensation scope.

  Deployment qualification still covers commercial GaussDB CN/DN and physical GSI, GBase 8s vendor HA, an OceanBase Oracle-mode writer and native tenant, and a dedicated GBase 8a MPP batch and receipt writer.

- [x] T-LG-02 · Nonempty adoption,constraints,cutover/failback · P1 · Depends on: RC-09, SO-01
  Deliver: Implement adoption/difference planning,constraint restoration,final source cut,write handoff and failback conditions;dual-write/bidirectional conflict policy is separately specified.
  Acceptance: AC-LG-02
- [x] T-LG-03 · ClickHouse/Doris/Hive production profiles · P1 · Depends on: JV-01
  Deliver: Verify visibility,dedup/batch receipts,restart,old-backup,cluster and gaps per product without claiming ordinary SQL cross-table atomicity.
  Acceptance: AC-LG-03
  - [x] ClickHouse 25.8.33.6, Doris 4.1.3 and Hive 4.0.1 each refuse receipt review and publisher reopen after removal of the exact native COMMIT receipt. The original business rows, transaction hashes, failing subscription ACK and healthy peer ACK remain unchanged.
  - [x] Local ClickHouse 25.8.33.6 Keeper client, Raft and part-transfer TLS pass across nine independently probed endpoints. Doris 4.1.3 passes APISIX HTTPS Stream Load, certificate refusal and original snapshot recovery. The two capacity sizes each have three runs on every analytical target.
  - [x] Eighteen repeated native analytical measurements verify exact row content and receipts. The capacity guide reports medians and ranges.
  - [x] Native Hive 4.0.1 verifies TLS at both remote Thrift Metastores, original catalog and receipt retention after the first member is killed, and same-Worker continuation.
  - [x] Native HiveServer2 SIGKILL and replacement at the same TLS endpoint preserve the external Metastore and warehouse. The SQL sibling advances, Hive catches up, and Worker restart preserves four native receipts.
  - [x] Native exact-content capacity samples pass at 128 and 512 rows per phase for ClickHouse, Doris and Hive on the recorded single-host hardware.
  - [x] Hive QJM passes active NameNode loss with one JournalNode offline, original warehouse blocks and receipts, and the old active rejoining as standby.
  - [x] Hive passes synchronous physical PostgreSQL catalog promotion while retaining live HiveServer2 and Metastore, original native table identity and receipts.
  - [x] Hive 4.0.1 retains the running HiveServer2, original PostgreSQL catalog, table identity and batch receipts after the first Metastore is killed. The Worker resumes.
  - [x] Three independent ClickHouse data replicas and three Keeper voters retain native UUIDs and receipts through route failover and separate majority outages.
  - [x] Native three-FE election and writer-BE loss preserve prior receipts and replay retained WAL through stable SQL and Stream Load entries.
  - [x] A replacement Doris FE reopens its original metadata after SIGKILL. The same Worker keeps its receipts and catches up automatically.
  - [x] Three native Doris BE replicas confirm with majority, hold prior receipts at minority, resume by error generation after recovery and catch up each original tablet copy.
  - [x] ClickHouse replacement process takes the same volume and HTTP entry after SIGKILL, verifies original UUID and receipts, and drains retained WAL.
  - [x] Hive 4.0.1 with an external PostgreSQL Metastore refuses a restored older nonempty warehouse and preserves the newer journal receipt.
  - [x] The current candidate repeats native original-volume restart and older nonempty backup refusal on ClickHouse 25.8.33.6 and Doris 4.1.3.
  - [x] With an external Hive Metastore and two HDFS DataNodes, one node loss preserves warehouse blocks and Worker delivery receipts. Original-volume recovery restores two copies per block.
  - [x] ClickHouse Keeper HTTPS verifies private CA trust, hostname checks and same-Worker retry after TLS transport loss.
  - [x] Native HiveServer2 binary TLS validates server identity and original receipts across Hive and Worker restarts.
- [x] T-LG-04 · Queue cluster and recovery profiles · P1 · Depends on: JV-01
  Deliver: Each queue verifies lost confirmations,election,durable receipts,resource loss,consumer dedup/backlog and skip-gap protocol with honest delivery/consumption boundaries.
  Acceptance: AC-LG-04
  - [x] RabbitMQ 4.1.4 verifies recovery of a native 400-row backlog at 1 and 2 vCPU, including transaction bytes, redelivery and consumer settlement. [Evidence](../../verification/README.md#rabbitmq-recovery-under-cpu-quotas)
  - [x] Pulsar 4.0.14 passes authenticated ZooKeeper quorum/client links and BookKeeper ledger TLS. Unauthorized and plaintext writes are refused. Container SIGKILL, re-election and retained backlog also pass. [Evidence](../../verification/README.md#pulsar-authenticated-internal-links)
  - [x] Native secure Pulsar verifies the original receipt, refuses an empty same-binding topic, continues after metadata election and deduplicates retained consumer backlog by event ID. [Evidence](../../verification/README.md#pulsar-original-topic-and-native-receipt-verification)
  - [x] In native PostgreSQL fan-out, deleting the original Pulsar topic preserves the message ACK and failure generation. SQL continues from the same slot after Worker restart and the Pulsar topic stays absent. [Evidence](../../verification/README.md#pulsar-original-topic-and-native-receipt-verification)
  - [x] Artemis 2.57.0 refuses a missing initialized queue on the promoted backup, keeps its original receipt and leaves the queue absent. [Evidence](../../verification/README.md#artemis-promoted-backup-queue-loss)
  - [x] Three RabbitMQ 4.1.4 nodes verify mutual TLS for Erlang distribution, leader loss, minority refusal, backlog and queue loss. [Evidence](../../verification/README.md#oracle-column-recovery-rabbitmq-node-authentication-and-review-template)
  - [x] The Controller approves a real MySQL 8.4.13 transaction skip to Redis and rejects a Viewer. Kafka 4.1.2 verifies the exact retained pre-send rejection through two Controllers with the native Topic UUID and RF3 control notice.
  - [x] Seven non-Kafka brokers verify an approved skip for a complete transaction rejected by message size before send, a separate SKIPPED receipt, the unchanged business receipt, and continuation at the next transaction. Redis verifies a lost journal commit after native confirmation with the same retained notice on retry.
  - [x] Artemis acknowledges and deduplicates rereads on a fresh non-destructive cursor. RocketMQ commits an independent consumer group offset and reopens there. Message size preflight covers transaction control messages before any write.
  - [x] All seven non-Kafka brokers verify stable notice IDs and exact retained bodies after confirmation succeeds and the journal commit is interrupted. Redis, RabbitMQ, JetStream, Classic and Pulsar also verify their native consumer acknowledgment boundaries.
  - [x] All seven non-Kafka targets pass approved gap observation, native confirmation and repeat lookup at the unchanged business cut. Redis also verifies consumer-group acknowledgment and deduplication after an interrupted journal commit.
  - [x] RabbitMQ 4.1.4 blocks new publication after removal or same-name replacement of the retained receipt stream, preserving the original ACK and receipt.
  - [x] Deleting the latest confirmed Redis COMMIT pauses delivery and retains its receipt across publisher restart. The Redis 8.0.2 restricted ACL passes with XRANGE.
  - [x] JetStream receipt loss preserves the original acknowledgement and error generation after Worker restart while SQL advances. A live publisher refuses a missing or replaced stream.
  - [x] Three NATS nodes establish route mutual TLS with per-node certificates and a private CA, deny an untrusted fourth peer, and preserve quorum recovery.
  - [x] Oracle to Pulsar and Artemis each uses the original broker storage and preserves prior message IDs and bytes through restart.
  - [x] PostgreSQL to native Artemis and RocketMQ retains prior message positions and bytes and catches up after broker restart while SQL continues.
  - [x] Single-broker ActiveMQ Classic resumes both PostgreSQL and Oracle CDC on the original KahaDB store. Single-broker Pulsar resumes PostgreSQL CDC and preserves ledger entries and raw bytes.
  - [x] PostgreSQL-to-JetStream fan-out survives stream leader SIGKILL. A minority holds confirmations while SQL delivery continues. Restoring an original replica catches up.
  - [x] PostgreSQL-to-RabbitMQ quorum fan-out passes election, minority receipt freeze, original-slot Worker restart, original-volume catch-up and byte-exact AMQP redelivery before manual ACK.
  - [x] Loss of an initialized RabbitMQ queue pauses publication at the original receipt while the sibling SQL subscription applies retained PostgreSQL WAL.
  - [x] Oracle to a single RabbitMQ broker keeps SCN, XID, RAW and event IDs. Worker restart catches up from its original SCN after the broker restarts on the same storage.
  - [x] Native PostgreSQL fan-out continues on the SQL subscription during a single Kafka 4.1.2 broker outage and retains Kafka offsets after recovery.
  - [x] Native Oracle snapshot and archived SCN restart to a single Kafka 4.1.2 broker retain original partition positions.
  - [x] Single-broker Pulsar private CA and JWT, certificate refusal and original-message restart.
  - [x] Pulsar with two brokers and three bookies verifies topic reassignment, insufficient quorum, retained-volume recovery and stable-event retry.
  - [x] Pulsar two-broker private TLS and Token with a native ZooKeeper leader election and fresh metadata commit.
  - [x] Native Artemis shared-store backup activated after primary SIGKILL. The stable endpoint reused the receipt and broker/queue identity.
  - [x] ActiveMQ Classic 5.19.12 passed shared KahaDB failover. The packaged publisher uses stable OpenWire and Jolokia entries to verify the original ownership and receipt and confirm the exact retry. The restarted former primary stays passive.
  - [x] RocketMQ 5.5.0 opt-in publisher passed native receipt reuse, actual promotion and unchanged progress below two synchronized replicas.
  - [x] The packaged MySQL CDC Worker resumes after SIGKILL, retains backlog below the RocketMQ replica minimum and delivers it when the original follower returns.
  - [x] Three Controllers elect a new leader after SIGKILL. The original Worker publishes on the same broker route with the same writer epoch.
  - [x] With only the elected RocketMQ Controller reachable, capture retains the transaction and both broker queues and receipts stay unchanged. Restoring the original majority resumes the same Worker.
  - [x] RocketMQ native consumer offset reopens and deduplicates three original records after the durable business commit.
  - [x] Deleting the RocketMQ topic on both live brokers preserves the original publication receipt while capture resumes after Worker restart.
  - [x] All seven non-Kafka publishers reverify the exact held skip notice before business continuation. Redis rejects the deleted native record even while an older duplicate remains and refuses the missing stream until it is restored.
  - [x] Kafka 4.1.2 confirms an approved skip on a three-replica Topic. After a journal rollback, the restarted Agent reuses the native record and advances only the failed subscription's logical ACK. The reopened publisher rechecks the receipt and applies the next transaction.
  - [x] Three Kafka 4.1.2 nodes use distinct certificates for mutual TLS on inter-broker and KRaft controller links. The internal listener refuses a connection without a client certificate. The same skip and recovery flow passes on this profile.
  - [x] RabbitMQ 4.1.4 quorum plus a three-member receipt stream retains the original cut through failover and resumes after the original majority returns. The optional publisher profile also refuses missing and same-name replacement streams. [Verification](../../verification/README.md#lg-04-local-message-cluster-acceptance)
  - [x] All eight native local topologies have election or promotion, receipt and resource-loss, durable consumer and approved skip evidence. ActiveMQ Classic refuses both purged ownership and older populated backups. [Verification](../../verification/README.md#lg-04-local-message-cluster-acceptance)
  - Site qualification covers independent host and storage failure domains, further internal TLS profiles, sustained capacity and application-specific consumer settlement.
  - [x] Redis 7.4.2 private-CA mutual TLS, original replica promotion, AOF confirmation and consumer-group recovery passed.
- [x] T-LG-05 · Optional storage and cross-node reachability · P0 · Depends on: CP-02
  Deliver: Local mode documents durable volume/pinning/disk-loss limits;external/shared modes are accepted per capability;move verifies logs,evidence,reports and secrets,not just cursors;independent journal infrastructure is not mandatory for every deployment.
  Acceptance: AC-LG-05
  - [x] Adopted reports and closed receipts, and private MySQL capture ZIP staging with offline verification.
  - [x] Approved ownership transfer preserves the exact MySQL ZIP as candidate read-only history after restart and loss of the shared and staging copies.
  - [x] Approved same-database transfer adopts original signed failure records and closed receipts. Both Controllers reopen the read-only history after candidate restart.
  - [x] One approved transfer adopts raw capture and signed failure history. Four staging failures are isolated. Both Controllers verify a common receipt after restart.
  - [x] Independent journal loss refuses native cut proof. Recovery restores read-only staging. Both entries block writer transfer and the original Agent resumes.
  - [x] Candidate-private closed-receipt inventory verifies after loss of the transfer archive and rejects an altered private copy.
  - [x] Candidate-private receipts enable approved same-store cutover after loss of the original Agent and transfer archive.
  - [x] The separate PostgreSQL profile resumes the same approved writer through candidate restart and two control rollbacks. MySQL and PostgreSQL keep the original cut.
- [x] T-LG-06 · Live K8s/CSI and node-fault acceptance · P1 · Depends on: CP-04, CP-07, LG-05
  Deliver: Verify upgrade/scale,pod/node failure,RWO/CSI remount,secret rotation and stale-owner fencing on a real cluster with published configuration/evidence.
  Acceptance: AC-LG-06
- [x] T-LG-07 · Large catalogs,transactions and hardware standards · P1 · Depends on: JV-02, LG-05
  Deliver: Bound memory/disk for large transactions/catalogs/slow sinks and publish multi-run hardware/workload results without linear extrapolation or count-only correctness.
  Acceptance: AC-LG-07
- [x] T-LG-08 · Historical DDL,types,indexes and state migration · P1 · Depends on: SO-01
  Deliver: Preserve source schema history,reviewed plans and identity keys;create first-release state directly without prerelease-candidate compatibility;verify current-state backup/restore,corruption refusal and product-specific limits.
  Acceptance: AC-LG-08
  - [x] A reviewed Oracle nullable NUMBER addition commits two PostgreSQL target layouts, schema history and the closed archived SCN together. Native rollback, approval replay and original-snapshot continuation pass. A mixed archive with undelivered selected DML refuses the plan.
  - [x] Oracle Free 26ai's online dictionary returns status 2 for DML before a nullable column addition. A dictionary extracted before the change and DDL tracking recover both layouts exactly on repeated reads.
  - [x] A retained source CASCADE replays on PostgreSQL 17.12 and 18.7 with the exact reviewed target table list and explicit RESTRICT. Out-of-scope foreign keys and changed native FK identities are refused. Source RESTART IDENTITY preserves the recorded generated value in plain PostgreSQL target columns and refuses targets with an owned sequence.
  - [x] PostgreSQL 17.12 and 18.7 verify one WAL Truncate message covering two independent keyed tables. Chrome shows affected subscriptions per table. A failing destination rolls back both truncates and DML while its peer commits independently.
  - [x] Managed PostgreSQL 17.12 and 18.7 TRUNCATE approval is restricted to administrators and idempotent. Explicit resume replays the unchanged source WAL. A failed target rolls back the whole transaction while its peer commits.
  - [x] MySQL 5.7 and 8.4 approve an exact secondary index rename, preserving native index identity across split recovery and rejecting a replacement with the same definition. PostgreSQL 17 and 18 approve a retained single-table TRUNCATE and replay the original mixed WAL transaction. Target SQL failure rolls back the whole transaction.
  - [x] MySQL 5.7.44 and 8.4.13 approve a nullable BIGINT UNSIGNED addition. Two PostgreSQL targets preserve the UINT64 maximum in NUMERIC(20,0) and resume on the original snapshots.
  - [x] Reviewed split MySQL secondary-index removal preserves the primary keys, original snapshots and the expected native index definitions at retry.
  - [x] Separate PostgreSQL databases pass durable approval, blocked ordinary resume, recovery of partial target commits, corrupted-intent refusal, native index verification and original-snapshot continuation.
  - [x] MySQL 5.7.44 and 8.4.13 pass reviewed nullable DECIMAL(65,30) addition, exact CDC and original snapshots on both PostgreSQL subscriptions.
  - [x] The openGauss native catalog verifies ordered indexes and primary keys in B mode. A, C and PG pass the catalog regression.
  - [x] MySQL 5.7.44 and 8.4.13 verify the retained original binlog Query event against native offsets and decoded SQL. Agent restart and later DDL leave the original evidence and checkpoint intact.
  - [x] OpenGauss PG mode confirms the planned ordinary indexes and retained primary keys against native catalogs before and after Worker restart.
  - [x] PostgreSQL persists and displays the original TRUNCATE relation OIDs, flags and transaction LSN. Rejecting corrupt evidence and restoring the stopped LOCAL journal preserve the original source cut and both target receipts.
  - [x] The PostgreSQL TRUNCATE review shows current publication renames, same-name replacements and removals in the console while preserving the original message and both source and destination cuts.
  - [x] Persist the PostgreSQL Relation, type modifiers and durable checkpoint for review.
  - [x] A native catalog comparison distinguishes a match, later column changes, renaming, removal from the publication and same-name replacement. The original message remains available when discovery fails and after restart.
  - [x] Explicit global primary and identity GSI require a distribution plan before business DDL, including reordered identity columns.
  - [x] Console and CLI preflight share the MySQL-to-Gauss writer policy and report complete counts with bounded details.
  - [x] Native PostgreSQL 17.12 review shows the TIMESTAMP type modifier change and retains the source LSN, snapshot and target rows.
  - [x] The current package verifies whole-transaction TRUNCATE refusal, two native target cuts and snapshots, coordinated restore, and openGauss keyless JSON replay across restart.
  - [x] Four native MySQL versions verify approved INT, BIGINT and JSON additions, four schema versions, atomic dual PostgreSQL updates, receipt retries and original-cut recovery after restore.
  - [x] Dual Controllers and Chrome approve the same retained native DDL and resume from the managed Agent receipt after restart.
  - [x] Original MySQL UNIQUE addition preserves or downgrades the PostgreSQL index according to each target policy.
  - [x] Oracle 26ai native archive reread verifies the original nullable NUMBER addition after later DDL and DML through the Controller.
  - [x] Oracle Free 26ai passes eighteen native checks with the pinned historical dictionary. The Worker replays the old layout before approval, then restarts at the verified DDL commit SCN and continues the same archive on both original PostgreSQL snapshots.
  - [x] Oracle nullable DATE and RAW additions each pass 18 native checks, with original schema, exact values, rollback and continuation. The current application also passes coordinated LOCAL restore. [Evidence](../../verification/README.md#oracle-column-recovery-rabbitmq-node-authentication-and-review-template)
- [x] T-LG-09 · Report retention and real-browser acceptance · P1 · Depends on: CP-06, SE-05, RC-09
  Deliver: Provide authorized report/receipt search,retention and active-file protection;real browsers verify cluster/session/confirmation/recovery/pagination and accessibility.
  Acceptance: AC-LG-09
- [x] T-LG-10 · External identity,immutable audit and Apache preparation · P2 · Depends on: CP-05, SE-05
  Deliver: Verify external identity/revocation,external audit and distribution conditions;complete license/NOTICE/SBOM/contribution docs without claiming Apache affiliation or trademark rights.
  Acceptance: AC-LG-10
  - [x] The exact external-JDBC package with Oracle products and Pulsar receipt verification passes 25 examples and five driver exclusions. A bound review form lists 145 components. [Evidence](../../verification/README.md#current-external-jdbc-package-and-distribution-review)
  - [x] An inventory-bound template identifies all 145 required reviews. Its blank entries are refused by the distribution gate. [Evidence](../../verification/README.md#oracle-column-recovery-rabbitmq-node-authentication-and-review-template)
  - [x] The refreshed external-vendor candidate passes 25 examples, excludes five drivers and links upstream material for 145 coordinates.
  - [x] The packaged managed PostgreSQL DDL candidate passes 25 configuration checks, five vendor driver exclusions and upstream material collection for all 145 components.
  - [x] Upstream artifact and POM collection identifies attribution research materials for all 145 packaged third-party coordinates. The draft materials preserve explicit parent and JAR origins for the release review.
  - [x] The refreshed external-vendor candidate passes the archive and 25 configuration checks and excludes five JDBC drivers. Formal package documents and source rights remain pending.
  - [x] The current external-vendor candidate passes its exact inventory, all 25 configuration examples and exclusion of five JDBC drivers.
  - [x] Add the Apache 2.0 source LICENSE, project NOTICE and Maven license metadata. Development JARs preserve project documents alongside dependency notices.
  - [x] Group driver and transport modules under `connectors/` and document the adapter, deployment and test entry points in both languages.
  - [x] The signed checkpoint retention tool can run on a schedule. MinIO verified the exact version and COMPLIANCE lock.
  - [x] Full audit events and their signed head share one immutable version. Native storage verifies continuity, exact recovery and offline verification.
  - [x] The exact-package inventory reviews outer and nested dependencies. Explicit review blocks unidentified JARs and incomplete legacy coverage.
  - [x] Fixed HTTPS OIDC account mapping and revocation passed two real Controller endpoints and the Accounts UI.
  - [x] Real Keycloak code and S256 PKCE login passed across two Controller routes. Local Viewer grants and both session revocations were verified.
  - [x] Signed Keycloak logout revokes linked sessions across both Controllers, preserves independent sessions and bearer access, and fences delayed callbacks.
  - [x] The explicit MinIO endpoint passed complete audit archives, retention, identical-version retry and exact recovery.
  - [x] Native APISIX 3.19.0 HTTPS gateway verified with two Controllers, both control stores, Keycloak and Chrome.
  - [x] The selected local APISIX ingress passed both shared control stores, verification of mapping and revocation, signed provider logout and loopback locked audit retention.
  - [x] The exact review draft preserves original attribution and is rejected by the distribution gate. [Evidence](../../verification/README.md#lg-10-local-ingress-audit-and-draft-distribution)

  Production deployment and formal publication have separate evidence and review requirements. [Release guide](../../en/release-inventory.md)

## Recent deliverables (not additional parent requirements)

| Parent | Reviewable delivery | State |
|---|---|---|
| RC-08 | Immutable verification scope and plan hash | DONE |
| RC-08 | Cross-entry ADMIN approval,durable commands and cancellation | DONE |
| RC-08 | Fresh full affected-table scans against sealed source roots | DONE |
| RC-08 | Atomic receipts/gap links and idempotent recovery | DONE |
| RC-08 | Console,authorization,late-response handling and bilingual FAQ | DONE |
| RC-08 | Distinct safe coverage,contiguous application and broker semantics | DONE |
| RC-06 | Before-image reconstruction, atomic target writes, cross-entry approval, and console | Java, DOM, both native target profiles and real CDC passed |
| RC-07 | Typed entry, JSON import, before/after approval and atomic batches | Bounded SQL profile passed |
| RC-09 | Cross-entry cancellation and original-request recovery | Passed with a native PostgreSQL destination |
