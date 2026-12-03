# Oracle, openGauss and distributed GaussDB

Qualify saved connections and external journal storage, then test source and destination recovery by database profile.

- **OG-01** Bind an Oracle journal schema through a saved connection and resume from its original position after a database restart.
- **OG-02** Reopen the original openGauss journal and destination with the same generation, snapshots, receipts and pending transactions.
- **OG-03** Verify exported snapshots, pgoutput changes, original-position recovery and missing-slot protection on a PG-mode primary.
- **OG-04** Verify native capture, distributed writes, transactional receipts and journal recovery on a commercial multi-CN/DN instance.
- **OG-05** Qualify Oracle destination writes and journal transactions by release, Wallet capture and native primary-standby recovery.
- **OG-06** Verify saved openGauss and GaussDB Developer connections and catalogs from Docker. Verify Developer writes, external journal recovery and automatic continuation at the original receipt after loss of one address.
- **OG-07** Unify source, destination and journal product IDs. Keep saved connection credentials and revisions, resume legacy receipt state, and run selected-table snapshots on the standalone source.
- **OG-08** Project and snapshot VARCHAR, VARCHAR2 and NVARCHAR2 into same-length PostgreSQL VARCHAR, and CLOB into TEXT. Explain byte and character units.
- **OG-09** Use Huawei documentation to separate centralized, direct-DN and coordinated CN decoding. Define the plugin, transaction boundary, durable positions and native acceptance.
- **OG-10** Report primary, compatibility mode, encoding, WAL and subscription state individually. Show the owner, verification SQL, remediation example and retry for failed checks.
- **OG-11** Use Huawei's centralized SQL LSN record format to test transaction boundaries, acknowledgement after persistence, incomplete transactions and replay after lost acknowledgement.
- **OG-12** Capture from the original slot on commercial centralized GaussDB for incremental messaging destinations, verify complete images and durable positions, and qualify same-slot recovery with the native engine.
- **OG-13** Report distributed GaussDB capture support separately after successful sign-in. Give the DBA commands to check the version and topology.
