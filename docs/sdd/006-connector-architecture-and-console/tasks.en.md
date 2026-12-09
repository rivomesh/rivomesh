# Implementation tasks

[Plan](plan.en.md) · [Acceptance](acceptance.en.md)

- [x] T-PE-01 · Task action state, scope and recovery guidance · P0 · DONE
- [x] T-PE-02 · Connection-first task creation and changes · P0 · DONE · PE-01
- [x] T-PE-03 · Connector capabilities and durable protocol boundaries · P0 · DONE
- [x] T-PE-04 · Independent PostgreSQL module and contract tests · P1 · DONE · PE-03
- [x] T-PE-05 · JVM metrics and lifecycle for all three roles · P1 · DONE
- [x] T-PE-06 · Page review, capability guidance and operation discovery · P1 · DONE · PE-02, PE-05
- [x] T-PE-07 · Runtime directory migration and distribution verification · P1 · DONE · PE-04
- [x] T-PE-08 · Console acceptance for existing advanced operations · P1 · DONE · PE-02, PE-03
- [x] T-PE-09 · Connector extension baseline and inventory · P0 · DONE · PE-03
- [x] T-PE-10 · Message destination contract and built-in migration · P0 · DONE · PE-09
- [x] T-PE-11 · External message destination acceptance · P0 · DONE · PE-10
- [x] T-PE-12 · Transactional JDBC destination extension · P0 · DONE · PE-04, PE-11
- [x] T-PE-13 · Message source capture and acknowledgment contract · P0 · DONE · PE-11
- [x] T-PE-14 · Analytical destinations and Doris compatibility · P0 · DONE · PE-12
- [x] T-PE-15 · Independent ClickHouse analytical profile · P0 · DONE · PE-14
- [x] T-PE-16 · External PostgreSQL journal storage · P0 · DONE · PE-12, PE-13
- [x] T-PE-17 · Redis key-value destination migration · P0 · DONE · PE-12, PE-14
- [x] T-PE-18 · MongoDB document destination migration · P0 · DONE · PE-12, PE-17
- [x] T-PE-19 · Historical starting point and failure receipts · P0 · DONE · PE-13, PE-16
- [x] T-PE-20 · Rolling external provider assembly · P0 · DONE · PE-15, PE-16
- [x] T-PE-21 · Relational snapshots to Parquet · P1 · DONE · PE-16, PE-20
- [x] T-PE-22 · Independent CSV snapshot connector · P1 · DONE · PE-16, PE-20, PE-21
- [x] T-PE-23 · Native snapshot Provider contract · P1 · DONE · PE-16, PE-20, PE-22
- [x] T-PE-24 · OpenSearch snapshot Provider migration · P1 · DONE · PE-23
- [x] T-PE-25 · Qdrant snapshot Provider migration · P1 · DONE · PE-23, PE-24
- [x] T-PE-26 · Apache AGE snapshot Provider migration · P1 · DONE · PE-23, PE-25
- [x] T-PE-27 · Native Provider assembly and legacy compatibility · P1 · DONE · PE-24, PE-25, PE-26
- [x] T-PE-28 · Product directory baseline rollout · P0 · DONE · PE-27
- [x] T-PE-29 · Separate ClickHouse and Doris product modules · P1 · DONE · PE-14, PE-15, PE-28
- [x] T-PE-30 · Standalone Parquet file Provider · P1 · DONE · PE-21, PE-22, PE-28
- [x] T-PE-31 · MongoDB source consolidation · P1 · DONE · PE-18, PE-28
- [x] T-PE-32 · Redis key-value source consolidation · P1 · DONE · PE-17, PE-28
- [x] T-PE-33 · Integrated product module release checks · P1 · DONE · PE-29, PE-30, PE-31, PE-32
- [x] T-PE-34 · Development startup and rollback · P0 · DONE · PE-28, PE-33
- [x] T-PE-35 · Provider release gate · P1 · DONE · PE-20, PE-27, PE-33
- [x] T-PE-36 · StarRocks product module · P2 · DONE · PE-29, PE-33
- [x] T-PE-37 · Consistent product directory names · P1 · DONE · PE-33, PE-36
- [x] T-PE-38 · Native operations in existing product modules · P1 · DONE · PE-35, PE-37
- [x] T-PE-39 · Independent product assembly and replacement · P0 · DONE · PE-35, PE-38
- [ ] T-PE-40 · Move native operations for all existing products out of the core · P0 · PARTIAL · PE-39
- [x] T-PE-41 · Standalone extension profiles in product directories · P0 · DONE · PE-39
- [x] T-PE-42 · Unified role catalog and pairing · P0 · DONE · PE-41
- [x] T-PE-43 · Remove direct production dependencies between products · P0 · DONE · PE-39
- [x] T-PE-44 · Explicit compatibility boundaries · P0 · DONE · PE-42, PE-43

### Product-directory installation

- [x] Freeze the original source tree and both distribution profiles. Record source and artifact digests separately.
- [x] Generate the default Maven assembly and verify a new message target with an external core, the console, a Worker, and restart recovery.
- [x] Move roadmap entries, assessments, artwork, and V1 profiles into product directories. Retain the catalog status and artwork URLs.
- [x] Use a declaration for JDBC connections and catalog browsing that are bound to one database. Migrate Oscar and track native driver and server verification separately.
- [x] Migrate the existing SAP HANA snapshot source, catalog, SQL workspace, and wizard. Compare the previous, bundled, and external product builds with one JDBC fixture.
- [ ] Qualify the snapshot source and SQL workspace with the native driver and an SAP HANA server.
- [x] Migrate the Kingbase driver, snapshot source, target admission and receipts, journal, workspace, and wizard. Verify prior settings and positions on native Kingbase, plus bundled restart and external loading.
- [x] Declare the Kingbase and GBase 8c V1 compatibility IDs in their product modules. Move the GBase 8c full-load source, JDBC target profile, journal, connection probes, catalog, workspace, and wizard.
- [x] Move the GBase 8s, DM, and Db2 full-load sources and physical connection profiles. Compare V1 fingerprints, source settings, and target settings.
- [x] Load GBase 8s, DM, and Db2 native catalog queries, workspace SQL rules, and JDBC session options from their product modules. Move DM and Db2 driver dependencies and journal SQL dialects into those modules.
- [x] Load the GBase 8s, DM, and Db2 target write dialects from product modules. Move GBase 8s legacy receipt selection, table locking, and the V1 destination ID into its product.
- [x] Move role evidence, version profiles, and connection endpoints for 13 relational products into product declarations. Use product declarations for Db2 and GBase 8s wizard settings, branding, and V1 IDs.
- [x] Move Oracle and SQL Server target SQL, type conversion, and JDBC sessions into their product modules. Load the Oracle journal dialect from its product module.
- [x] Move Oracle and SQL Server target grant observations and historical receipt migration into their product modules. Keep journal fences in the host. Verify Oracle forward migration, rollback, shared subscriptions and checkpoint continuity on a native database.
- [x] Load SQL Server CDC and historical LSN verification, plus Oracle LogMiner, archive evidence and Flashback, through database source providers. Retain V1 options and source fingerprints.
- [x] Load restricted SQL Server query compilation, permission checks and scoped metadata from its product module.
- [x] Load V1 broker options and recovery command identifiers from product declarations. Compare old task fingerprints and stored control operations.
- [ ] Move the remaining DM historical receipt maintenance. Qualify Db2 and SQL Server paths on native databases.
- [ ] Migrate MySQL family and OceanBase capture, targets, journals, native recovery and catalogs. Load GaussDB and openGauss replication, dialects and recovery from product modules.
- [ ] Consolidate the remaining Oracle and SQL Server catalogs, wizard profiles and recovery admission rules. Move local journal storage and the remaining product roles out of the host, and remove copied host adapters.

### MySQL product migration

- [x] Load MySQL DDL review, replay and retained transaction archives from the product JAR. Preserve V1 configuration, pending intents and receipts, and audit remaining host references.

### MySQL core reference audit

- [x] Resolve the V1 default source, engine names, saved group field, catalog handling, and query rules through product declarations. Relocate integration fixtures, require a clean runtime scan, and verify registry compatibility in both directions.

### Gauss family and PostgreSQL migration

- [x] Load GaussDB capture recovery, source schema migration, and target review through connector contracts. Remove the host-compiled sources.
- [x] Declare V1 DDL policy, Worker events, topology acceptance, pairings, and wizard data in the product directories.
- [x] Declare PostgreSQL maintenance commands, approval requests, receipt errors, and historical starts in the product module. Keep transaction fencing, authorization, and durable state in the shared control plane.
- [ ] Qualify native capture and automatic DDL replay on commercial centralized, coordinator, and direct data node deployments.


### Gauss family and PostgreSQL residue cleanup

- [x] Resolve JDBC URL grammar, default ports, database names, and catalog observation settings through a protocol provider.
- [x] Extract coordinator snapshots, shared relation safety checks, and temporal encoding. Preserve partition admission, data types, and checkpoint semantics.
- [x] Declare historical errors, maintenance guidance, plan filenames, and catalog format metadata in the product module. Verify all four product boundaries with the case-insensitive residue scan.
