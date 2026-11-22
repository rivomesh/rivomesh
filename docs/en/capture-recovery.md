# Capture recovery

[中文](../zh-CN/capture-recovery.md)

When a V3 task enters `ERROR` during source connection, reading, decoding, snapshot, discovery, DDL or normalization, an administrator can open **Review capture recovery** in the failure card. In a fixed-Agent deployment either controller routes the read to the owning Agent. The report lists potentially affected subscriptions, the original checkpoint hash, source admission and the recovery steps.

```sh
java -jar rivomesh.jar review-source /etc/rivomesh/tasks/pipeline.yml
```

The review checks the pipeline identity, original position and snapshot dependencies. It performs admission reads against the source. Refresh and repeat the review if the task generation, checkpoint or configuration changes during the check.

| Observation | Recovery step |
|---|---|
| `SOURCE_LOG_GAP` | Preserve the GTID and any retained binlogs. Restore the missing logs or have the database operator restore an eligible primary with complete history. Retry the original checkpoint after review. |
| `POSTGRESQL_REQUIRED_WAL_UNAVAILABLE` | Preserve the original slot, required WAL, journal and LSN evidence. Evaluate whether the original slot and WAL can be recovered. Review a new baseline and the affected destinations when recovery is unavailable. |
| `SOURCE_CHECKPOINT_AVAILABLE` after decode, DDL or snapshot failure | Preserve the original event, resolve the decoder, schema or read permissions, then retry. Admission confirms the original source position meets the recovery checks. |
| `UNPROVEN_SOURCE_RANGE` | Verify transaction boundaries and contents against the original logs and checkpoint. Include every subscription in the potential impact. |

For a MySQL DDL failure, the report can compare the latest recorded schema with the current catalog. It lists bounded changed-table details, visible column changes, identity-key changes and definition hashes. The source catalog may already include later DDL. Resolve the required schema changes before retrying, and preserve the original binlog position.

The capture recovery page also displays the original MySQL binlog Query event. It binds the blocked GTID, source server UUID, binlog file and event offsets, default database, and SHA-256 and byte length of the decoded SQL text to the intact journal checkpoint and failure generation. The original SQL text is absent from the journal evidence and API. Preserve the source binlog if the original statement is needed for a migration plan. A later DDL can change the current catalog comparison while the original Query event stays available. The review does not apply a schema change or move the checkpoint. [Native verification](../verification/README.md#mysql-original-binlog-query-event)

### Apply an approved MySQL column addition

The CLI recovery profile supports one original `ALTER TABLE … ADD [COLUMN] … INT|BIGINT [UNSIGNED]|JSON|DECIMAL(p,s) [NULL]` event that appends a nullable signed integer, unsigned BIGINT, JSON or exact DECIMAL column to a captured table with a primary key. All subscriptions use PostgreSQL and the external journal uses PostgreSQL. When they share the journal JDBC URL and one target account, one database transaction completes the approval. The account needs access to the journal and target metadata schemas, permission to create the journal receipt table, and permission to lock and alter the mapped destination tables. An unsigned BIGINT uses PostgreSQL NUMERIC(20,0) to preserve the complete unsigned 64-bit range. Each mapping uses its own destination schema. Rivomesh requires exclusive application writes on the destinations.

Use explicit precision and scale for DECIMAL, with 1–65 digits of precision and 0–30 decimal places within that precision. The review binds the exact source declaration and scale to the approval. MySQL 5.7.44 and 8.4.13 passed the 65-digit development profile. [Native evidence](../verification/README.md#mysql-reviewed-decimal-addition)

The same approval flow handles `ALTER TABLE … ADD [UNIQUE] INDEX … (column, …)` for a plain secondary BTREE index on a keyed table. Preview shows the PostgreSQL projection per subscription, including preserved uniqueness or the configured ordinary business index. The existing identity key, columns and snapshots stay in place.

For a planned change, quiesce source application writes and wait for every subscription to acknowledge the last captured transaction before issuing the DDL. Recovery also accepts an unplanned change when capture and delivery stopped at the same cut. Keep the decoded original Query text in an operator-private file. Use its exact bytes, including any terminator or whitespace present in the event. Obtain the current capture failure generation from `status` or the recovery report.

```sh
java -jar rivomesh.jar plan-mysql-ddl pipeline.yml original-query.sql <failure-generation>
java -jar rivomesh.jar apply-mysql-ddl pipeline.yml original-query.sql <failure-generation> <sha256> <request-uuid>
java -jar rivomesh.jar resume-pipeline pipeline.yml <resume-generation>
```

Review the source GTID, the named destination relations and the schema digests. Pass the exact reviewed SHA-256 and assign a UUID to the operation. The apply command verifies the plan again. It commits the new column in each mapped PostgreSQL table, the next schema version, the source GTID and the operation receipt in one transaction. Existing rows receive SQL NULL for the new column. The original snapshot ID, counts and target transaction acknowledgment are preserved. Use the receipt's `resumeGeneration` to authorize capture, then start the standalone Worker if it exited. If the apply response is lost, repeat it with the same digest, failure generation and UUID to retrieve the receipt.

`MYSQL_DDL_SOURCE_HEAD_CHANGED` means the current catalog may include later transactions. A writer change raises `MYSQL_DDL_SOURCE_AUTHORITY_CHANGED`. Preserve the original source binlog and review recovery at a proven catalog boundary. Back up the journal, target metadata and business schemas in one PostgreSQL backup while the Worker is stopped. Keep the original MySQL binlogs through the recovery window. For a restored database, verify the receipt and both source and delivery positions before starting the Worker. Other DDL shapes and unresolved data gaps require a separate recovery plan.

The same operator approval can remove one existing plain secondary BTREE index with `ALTER TABLE … DROP INDEX`. Each target must retain the expected index definition before removal. A split approval verifies the first target after partial completion, retains the primary key and resumes the original snapshots. [Native checks](../verification/README.md#mysql-reviewed-secondary-index-removal)

A reviewed `ALTER TABLE … RENAME INDEX old TO new` or `RENAME KEY` changes one secondary B-tree name. The plan shows the old and new projected names under each subscription policy. PostgreSQL renames the actual index and retains its original OID and filenode. On split-journal retry, a replacement index with identical columns and uniqueness fails the native cut check.

#### Recover an approved change across PostgreSQL databases

Separate PostgreSQL databases use a durable intent in the original external journal. Each target commits its reviewed DDL and schema receipt in its own transaction. The journal advances the source position only after every target is verified. A target can expose its new column or index before the other targets finish. Keep other writers and schema changes fenced during the approval.

`MYSQL_DDL_MIGRATION_PENDING` blocks ordinary Resume. Repair the original target connection or database condition, review the pending plan, then apply the same approval SHA-256 and error generation. A new authorized request can pick up the original intent. Rivomesh checks the original target database and table identity, receipt, exact column or index shape, and snapshot before completing the remaining databases. An altered or missing intent, older schema receipt, or changed target is rejected. Keep all involved databases and the source logs in the coordinated backup set.

The database sessions must pass the existing PostgreSQL DDL safety checks. The target account needs access to the native identifiers returned by `pg_control_system()` and `pg_database` in the split profile. Verify with the production accounts before approval. [Native checks](../verification/README.md#mysql-ddl-recovery-across-postgresql-databases)

#### Approve from the console

Open **Review capture recovery** from the failed task, then select **Review schema change**. The owning Agent rereads the original MySQL Query at its binlog position and verifies the checksum, recorded digest, GTID and current catalog. The console shows the source object, GTID, proposed change and affected destinations. Acknowledge the plan and choose **Approve and apply**. Review the operation receipt before selecting **Resume after repair**.

Both Controllers use the same durable approval command. If the Agent is offline, the command waits for that Agent. On restart it rechecks the same digest and executes once. The original snapshots and destination acknowledgements stay in place, and the task pauses at the new resume generation. The original CRC32 Query event must remain readable at the source. Approval carries the task revision, failure generation, plan digest and request ID.

For API review use `POST /api/tasks/{id}/mysql-ddl/review` with `expectedRevision` and `failureGeneration`. Apply at `POST /api/tasks/{id}/mysql-ddl/apply` with the same fields, the returned `approvedSha256` and a canonical UUID in `X-Request-ID`. Browser sessions use the existing CSRF checks. In either CLI command, use `--binlog` in place of the original SQL file to reread the native event.

### FAQ

Oracle nullable column approval uses the original archived DDL identity and a separate closed SCN. Follow the Oracle procedure for supported targets, rollback, restart and a mixed-data archive that still needs replay. [Apply a reviewed Oracle column addition](oracle-source.md#apply-a-reviewed-oracle-column-addition)

**Why does the destination have data while capture remains paused?** The destination may retain data delivered before the failure. Check the source checkpoint and each subscription acknowledgment to establish its progress.

**When can I skip a transaction?** Use the [transaction skip](transaction-skip.md) workflow when a complete destination transaction is available for review, the target state is established and the approval requirements are met. RC-04 tracks subsequent source-range quarantine and approved exclusion.

### Native MySQL transaction headers

For a supported `SOURCE_DECODE` fault, the review can show the first transaction after the durable checkpoint. It reads up to 256 native event headers from the same server and binlog file, requires continuous offsets through `Xid`, and lists the GTID, file coordinates and affected tables. The `nextTransactionHeaders` field uses `BINLOG_HEADERS_ONLY` as its scope. Retain the original binary log for row-content review and approvals. Rotation, a gap, a backend change, unfamiliar events or an incomplete boundary can leave the header evidence absent. Read permissions follow the existing MySQL replication account. [MySQL binary log event reference](https://dev.mysql.com/doc/refman/8.4/en/show-binlog-events.html) · [Native evidence](../verification/README.md#mysql-decode-header-review)

Verify the complete transaction byte range once the capture lease has cleared. The supported initial profile covers one CRC32 binlog row transaction up to 4 MiB. The verification reads the retained source range over the replication connection, checks every event checksum and matches the GTID and file offsets through commit. The CLI prints the digest and metadata.

```sh
java -jar rivomesh.jar review-source /etc/rivomesh/tasks/pipeline.yml --verify-contents
java -jar rivomesh.jar review-source /etc/rivomesh/tasks/pipeline.yml \
  --retain-contents /var/lib/rivomesh/source-evidence
```

For retention, create the operator-owned directory with `0700` on a filesystem supporting hard links. Each `0600` archive contains the context, checkpoint hash and exact binary frames. Retrying the same retained evidence reuses its SHA-addressed file. Include the directory in your protected evidence retention and backup policy because the binary frames contain row values. Both commands preserve the original journal checkpoint. [Native evidence](../verification/README.md#retained-mysql-binlog-contents)

### Retain from a management entry

An administrator can select **Retain original transaction** after reviewing the native boundary. In a separated cluster the durable command goes to the Agent that owns the task. The command binds the reviewed boundary hash, configuration revision and capture error generation. Inspect the command receipt for the archive file and SHA-256. The binary event contents stay in the Agent's private `capture-evidence/<taskId>` directory, with a 256 MiB per-task archive budget. The original capture position and error remain unchanged. A retry with the same request observes the same receipt across management entries.

For API clients use `POST /api/tasks/{id}/actions` with an `X-Request-ID` and the reviewed values.

```json
{
  "action": "CAPTURE_RETAIN",
  "expectedRevision": "<task revision>",
  "errorCount": 4,
  "boundaryHash": "<nextTransactionHeaders.boundaryHash>"
}
```

New archives retained through global task control also have a private authentication receipt. The original Agent signs the exact archive filename, byte count and SHA-256, together with the owner directory, task, configuration fingerprint, journal generation, checkpoint, error generation and reviewed boundary. The Agent creates this receipt before publishing the raw file. If interrupted between the two writes, retry recovers only when the original binlog can be read again and the bytes match. Back up the receipt and its Agent-local key alongside the raw archive under the same private access controls. Archives written before this change can still be reviewed through their existing recovery paths. An Agent can verify an archive with this receipt through [the handoff custody probe](global-control.md). It grants no transfer or recovery authorization.

Native acceptance uses a full-image MySQL 8.4.13 commit that exceeds the configured row limit. The original Agent retains the native bytes, then replays the same GTID after an approved increase to the row limit. Both SQL destinations match the source, and the journal generation, fingerprint and snapshot IDs stay the same. After the task drains, the candidate verifies the separately mounted raw archive. The custody probe reports the original task owner and returns `executionAuthorized: false`.

The internal offline staging helper accepts the authenticated preparation identity, the bound candidate identity and the exact raw archive descriptor that both Agents verified. It stores the verified ZIP and a sealed binding in the candidate's private `handoff-raw-staging` directory. Once sealed, the candidate can inspect the exact bytes without the shared mount. The stage contains the archive and receipt, with the raw events still inside the ZIP. The original Agent keeps its HMAC key, and the stage reports `executionAuthorized: false`. A caller must verify preparation authority and freshness before staging.

### Approve a source transaction skip

After retention succeeds, select **Review source transaction skip** from the operation receipt. Check the single GTID, affected tables and all affected destinations. Enter a reason and confirm the impact. The task stays paused after the skip.

This profile requires a same-file, committed row transaction with the original checksummed binlog bytes retained. Mapped affected tables require a completed InnoDB snapshot with a primary key. Affected destinations use transactional SQL. Keyless tables, unsupported target protocols, incomplete snapshots or a native boundary that can no longer be verified require recovery of the original source or a reviewed rebuild. If MySQL purged required logs, retain the archive and recover the logs or choose an eligible source with the required history.

On success the journal records the exclusion and adds exactly that GTID to the capture position. Destination acknowledgments remain at their previous positions. After **Resume**, later transactions can be delivered, while each affected destination's contiguous applied position stops at the source gap. **View source gaps** shows the durable receipt after Agent restart. Reconcile the affected tables and verify a common cut before business takeover. The original exclusion remains in history.

API clients send `CAPTURE_EXCLUDE` to the same actions endpoint with an `X-Request-ID`, `expectedRevision` and the plan's `errorCount`. Include `captureExclusion` with `boundaryHash`, `archiveSha256`, `planHash`, `reason` and `acceptDataLoss: true`. Administrators can list receipts through `GET /api/tasks/{id}/capture-exclusions?limit=20`. Pass the returned `nextCursor` as `after` to read the next page.
