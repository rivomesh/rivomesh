# Console, multiple tasks, and deployment

Updated: 2026-11-22. 中文：[控制台与部署](../zh-CN/console-and-deployment.md). This page describes implemented behavior; see [platform design](platform-design.md) for the full roadmap.

## Runtime scope

Load independent task configurations into isolated JVMs with bounded heap and concurrency. The V1 YAML supports explicit mappings, SQL and message fan-out, keyless rows, JSON, supported generated columns and local or external journals. The wizard lists the source and destination profiles reported by the capability catalog. [Task manual](pipeline.md) · [Messaging contract](messaging.md)

The bilingual workbench provides creation, connection/source-object checks, start/stop, shared pause/resume, progress/backlog, and operation history. Independent VIEWER/OPERATOR/ADMIN tokens enforce access. ADMIN can edit configuration, rotate credentials and restore revisions. Row validation and reviewed repairs at a common paused cut are available; Correction, transaction skip and cutover are available for specific target profiles. See [validation](managed-validation.md) and [repair](managed-repair.md).

Local task control is the default. Opt in with `cluster.sharedAccess=true` and `cluster.sharedTasks=true` for fixed-owner global tasks. Any entry manages authorized remote tasks while distinguishing durable admission, actual outcomes and uncertainty. See [global control](global-control.md) for private directories/keys, upgrade refusal, Helm and native two-node deployment. See the qualified Ratis task-journal profile below for automatic takeover.

### Fixed-member Ratis profile

Ratis uses private state directories with embedded H2. On Linux and Docker, use `cluster.ratis.peers` for loopback ports in one network namespace. Use `cluster.ratis.peerAddresses` with mutual TLS for separate hosts or container addresses. Give each peer its own certificate from a dedicated cluster CA, with the advertised hostname in the certificate SAN. See the [Ratis setup and operations guide](../sdd/003-ratis-control/plan.en.md) for logs and recovery.

Set `ratis.enabled=true` in Helm or apply the [native Kubernetes manifest](../../deploy/kubernetes/rivomesh-ratis.yaml). Both deploy a StatefulSet, a private PVC per member and a headless service for Raft. Choose the replica count on first deployment. Retain hostnames, member IDs and PVC identity. Controlled membership changes are tracked under T-RT-05.

### Control task execution across the cluster

Open **Nodes** from any available Ratis console as an administrator. **Pause tasks on this node** withdraws execution authority from managed Workers on the selected node. Other nodes continue their own tasks. You can also pause a single registered task in a node's task list. The command checks the current owner and task revision. A cluster-wide administrator can **Stop all tasks**. The hold also applies to offline nodes when they return. **Release cluster stop** preserves individual node holds and each task's own paused or stopped state.

The operation receipt confirms that Ratis committed the policy. The node status shows whether its Workers are still exiting or have exited. A disconnected node loses execution authority when it learns the new policy or its existing lease expires. A deliberate node pause keeps task ownership in place for resumption on that node. These controls apply to console-managed Workers. Upgrade all existing members to a release that supports this policy before using the cluster execution holds.

Clusters with Ratis task commands can start journal object migration from any console. Stop the task as an administrator. Task details show the migration action when they detect a legacy journal layout. The current owner executes the command, and its receipt is available across nodes. A dedicated PostgreSQL journal was verified through owner restart and original-position recovery.

When the journal and destination share a PostgreSQL database, a Ratis console can preview and apply an ordinary table rename or cross-schema move after the task stops. The cluster reserves the namespaces involved before the owner changes the table and receipts in one database transaction. A destination belonging to another task blocks the move. A confirmed rollback releases the temporary reservation. Successful cutover resumes delivery from the original checkpoint.

### Voting members and fault tolerance

| Ratis voting members | Online votes required to commit | Voting members that can be unavailable |
| --- | --- | --- |
| 1 | 1 | 0 |
| 2 | 2 | 0 |
| 3 | 2 | 1 |
| 4 | 3 | 1 |
| 5 | 3 | 2 |

Without quorum, the cluster refuses control writes and managed execution stops as its leases expire. When quorum returns, the original policy and receipts are available. To keep control of two execution nodes after losing one, deploy two execution members plus one voting-only member. To keep control of three execution nodes after losing two, use three execution members plus two voting-only members. Four or five execution nodes need three or four additional voting-only members respectively to keep quorum with one execution node, provided all additional members remain available. [Raft paper](https://raft.github.io/raft.pdf)

On Linux, Docker, and manual Kubernetes deployments, set the same `cluster.ratis.voterOnlyNodes: [voter-c]` on all members. In Helm set `ratis.voterOnlyOrdinals`. For example, `--set 'ratis.voterOnlyOrdinals={2}'` makes Pod ordinal 2 a voting-only member in a three-member cluster. That member votes, persists the control log, and can serve the console with zero task capacity. Give each voting member independent persistent storage, and spread the required votes across the deployment's failure domains.

The Ratis control quorum preserves cluster policy, task ownership, and operation receipts. Fixed ownership and a local persistent volume are the defaults. In the Ratis console, enable **Automatic task failover** when creating a MySQL → PostgreSQL snapshot and CDC task. With control and data quorums and available executor capacity, the task can move after loss of its owner and journal volume. [Automatic failover setup and operations](../sdd/003-ratis-control/plan.en.md)

### Configure by node count

| Topology | Bootstrap | Control after a failure |
| --- | --- | --- |
| Standalone | Use the default controller configuration and a durable directory. Set the peer list and replica count to one for single-member Ratis. | Resume on the original node with its persistent state. |
| Two voters | Use the same cluster ID and peer list, with separate node IDs, directories and certificates. | Both votes are required. Restore the original member with its original volume after one leaves. |
| Two executors and one voter-only member | Include all three members and mark the third voter-only. | Two online votes can commit commands. Task takeover also needs the required journal and execution resources. |
| Three to five voters | Give each member a separate volume and distribute their placement across the site's failure domains. | Three voters require two votes. Four or five voters require three votes. |

**Linux.** Use the [Linux service setup](#linux-service) for a standalone controller. For a new pair or larger cluster, use the [mutual TLS example](../sdd/003-ratis-control/plan.en.md#enable-mutual-tls-across-separate-addresses). Share the cluster ID and `cluster.ratis.peerAddresses` across nodes. Give each node its own address, ID, certificates and state directory. Start the service with the node's own `platform.yml`. Use the same `voterOnlyNodes` list on all members when the topology includes voter-only members.

**Docker.** Use [Compose](#docker) for a standalone controller. On separate Ratis hosts, start each node from the [container platform configuration](../../deploy/container-platform.yml), retain its container port and data paths, and add the TLS settings and member addresses above. Mount each node's configuration, certificates and private key with an independent `/app/data` volume. Publish the Raft port on the host's private address. Set `RATIS_PRIVATE_IP` to that address. The private `platform.env` holds the console token and Ratis command key. Configuration, certificates and the node private key must be readable by container UID 10001.

```sh
docker run -d --name rivomesh-node --env-file ./platform.env \
  -p 127.0.0.1:8080:8080 -p "${RATIS_PRIVATE_IP}:19111:19111" \
  -v "$PWD/platform.yml:/app/config/platform.yml:ro" \
  -v "$PWD/tls:/app/config/tls:ro" \
  -v rivomesh-node-data:/app/data rivomesh:0.1.0-SNAPSHOT
```

**Kubernetes.** Follow the [Secret and certificate setup](../sdd/003-ratis-control/plan.en.md#deploy-with-helm-or-the-native-statefulset). Set `ratis.replicas` to the desired fixed count from one to five at bootstrap. This example reserves ordinal 2 for voting only. For a native deployment, use the [three-voter manifest](../../deploy/kubernetes/rivomesh-ratis.yaml) or render the selected configuration and apply it with `kubectl`. Use the [membership workflow](../sdd/003-ratis-control/plan.en.md#change-voting-membership-in-the-console) when resizing an initialized cluster. Choose one of the following deployment methods.

```sh
# Deploy with Helm
helm upgrade --install rivomesh-raft deploy/helm/rivomesh -n rivomesh \
  --set ratis.enabled=true --set ratis.replicas=3 --set 'ratis.voterOnlyOrdinals={2}'

# Render and deploy with kubectl
helm template rivomesh-raft deploy/helm/rivomesh -n rivomesh \
  --set ratis.enabled=true --set ratis.replicas=3 --set 'ratis.voterOnlyOrdinals={2}' > rivomesh.generated.yml
kubectl -n rivomesh apply -f rivomesh.generated.yml
```

Check member identity, execution role and online votes under **Nodes**, and check `/readyz` at bootstrap. The control group commits commands. Automatic takeover of a task with a local journal also needs its independent data group, data quorum and an executor with capacity. Keep one volume per Raft member and restore a member using its original identity and volume.

## Local startup

See [local development and logs](local-development.md) for the source build, IDE startup, foreground tasks and logging flags.

Use Eclipse Temurin 21 LTS for Maven, the Controller, the Agent and each Worker.

```bash
./build/maven -s build/settings.xml verify
export RIVOMESH_TOKEN="$(openssl rand -hex 32)"
# Also export MYSQL_PASSWORD / GAUSSDB_PASSWORD before startup if tasks reference them.
java -Xmx128m -jar runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar serve config/platform.yml
```

Open http://127.0.0.1:8080 and enter RIVOMESH_TOKEN. Default binding is loopback; tokens require at least 24 bytes and never belong in URLs. Use an appropriate TLS entry point/tunnel for remote access; the embedded server currently serves HTTP.

Creation does not start replication. Check connections/objects first, then start. Checks read source definitions and test target connectivity without DDL; startup still validates empty initial targets and DDL/replication privileges. Advanced candidate-node configuration can be loaded from files.

## Independent connection directory

Administrators use **Connections** to register database, analytics and messaging addresses. Enter sensitive values in the credential field. MySQL accepts a server address without a database. Oracle accepts a service name or SID. Enter a new credential or explicitly clear the stored one when changing the account or address.

All connectors use the connection scopes granted to users and roles. Read, submit, approve and execute permissions apply without extra connection or data type switches. Approval alone does not grant data reads. Existing all-connection grants now cover supported resources that previously required activation. Review the affected roles. Cross-database write limits and database privileges still apply.

List logical databases uses INFO to display DB 0 and populated databases on standalone Redis, up to 100. Cluster and unknown topology disable SELECT. Instance metrics reports the current node’s sample time, memory in bytes, clients and cumulative hit percentage. Missing samples are unavailable. Both features require Redis INFO access.

Scan by glob and type, optionally grouped by colon. Expand a key and choose `TYPE`. Inspect string prefixes using `GET` or `HEX`, or use Browse members for hashes, lists, sets and sorted sets. Keys with spaces can be selected directly. Completion suggests supported read shortcuts and loaded single-token keys only. `KEYS *` requests one `SCAN` page. Empty pages can have successors. Concurrent mutations can cause duplicates or omissions. Restart the scan to refresh.

In MongoDB, load collections, expand one and specify an equality field, type and value. Use comma-separated projection fields or leave blank for all. MongoDB includes _id by default. Open a document for extended JSON. Indexes require listIndexes permission. Counts cover only the first 500 matches in ascending _id order, grouped by one top-level field.

With submit or direct execution access, open the MongoDB document change panel. Choose create, replace or delete and enter `collection/id`, such as `orders/123`. Use an Int32 or a lowercase 24-digit hexadecimal ObjectId. Insert a template for a new document or load the complete original for replacement or deletion. Use canonical Extended JSON with an Int64 `version` starting at 1. The editor increments it on replacement. Preview one document at a time, up to 8192 characters each for the original and proposed document. Replacement removes omitted fields. Submit for approval and execute after approval, or use direct execution when authorized. Reload and preview again if the collection was recreated or the document changed during review. The database account needs listCollections, read and corresponding write privileges. Views, capped collections and time-series collections cannot be edited.

Restricted query history is separated by tenant, account, connection revision, query profile and database selection. The old shared history cannot be assigned to a database reliably and is omitted from the panel. Existing audit records are retained.

For EMQX 5.8.8 create a separate source-only connection using the HTTPS management origin, API key as username and API secret as password. Use a system-trusted certificate. HTTP is limited to 127.0.0.1. MQTT connections remain for sync. Browse nodes and message counters, clients and sessions, subscriptions and current routes. Pages contain at most 50 items, responses are limited to 1 MiB and no payloads are fetched.

- Kafka users can expand a topic and enter a known group ID. End offset minus committed offset measures offset distance. Actual record counts can differ. Refresh the same page after 1 to 60 seconds to compare offset rates. Missing commits remain missing.
- Redis Streams users can expand a stream and group to see consumer count, last delivered ID, pending entries and undelivered entries. Unknown lag remains missing. Browsing reads no payloads and acknowledges no messages.
- NATS JetStream users can expand a stream and consumer to inspect undelivered, unacknowledged and redelivered entries and waiting pull requests. Browsing creates no consumer.

Expand a topic, insert its cursor and select Read by position. Specify a partition, position and a limit from 1 to 25. Use decimal offsets for Kafka and ledgerId:entryId for Pulsar. This form preserves the editor draft and does not show payloads or commit offsets.

**Kafka consumer offsets**. Stop every instance in the group. Record the topic, partition and committed offset. Expand “Change consumer offset”, enter the group and the old and new positions, then preview. Review the direction and target before submission or direct execution. A different reviewer approves the request and the requester executes it. Read-only accounts cannot change offsets.

Moving from 120 to 100 may process records again. Moving to 140 skips intervening records. Keep the group stopped and avoid concurrent offset changes through other tools. Refresh the group position before resuming consumption. If the outcome is unknown or readback fails, check the broker before submitting another request.

Select “Sample masked structure once” in the position form to add a masked structure column and a clipping flag. Each sample uses up to 6000 bytes. Dots replace names and values. The next form opens with sampling off. Replay and skip operations require an inactive Kafka group with an existing committed offset.

Enter a Pulsar tenant, namespace or full topic name directly to access an authorized path when root listing is denied. A successful connection probe does not establish topic listing permissions. Browsing creates no subscription.

For a Pulsar connection with the source role, users with submission or direct execution rights can open the publication form. Enter an existing persistent topic such as `persistent://public/default/orders`, a partition number (0 for an unpartitioned topic) and up to 6000 UTF-8 bytes. Reviewers can see the payload. Refresh the preview if the topic tail changes. If readback fails after broker acknowledgement, check the receipt before considering another send.

For Redis 7 strings, use the existing change permissions. In standalone mode, a member with submit or direct access runs a native query, expands “Preview string replacement” and fills in the key, full original and new value. Check the preview and confirm submission or direct execution. A reviewer selects the same connection and opens “String changes” to inspect both values and approve or reject. After approval the original applicant refreshes changes and executes. Read-only members cannot make changes.

Requests expire after ten minutes or at key expiry, whichever comes first. A changed original value or expiration prevents replacement. Disabling data reads also revokes replacement access. After a standalone restart, refresh String changes to see submitted requests and receipts that are still valid. Preview-only drafts must be reentered. Approved changes never run automatically on restart. If a response is lost, check audit and actual data before attempting another write. Clusters currently support preview only.

Redis readers can inspect supported key types, accessible logical databases, instance metrics and redacted slow logs. Submission, approval and direct execution retain their connection roles. Changes are limited to the configured database. Stream details page through entries by ID without advancing consumer offsets.

- Collection drafts. Single-member commands include `HSETNX h field value`, `HDEL h field`, `SADD s member`, `SREM s member`, `RPUSH l value`, `ZADD z NX 2.5 member` and `ZREM z member`. Preview before submitting or confirming execution. An addition to a missing key prepares creation. Removing the last member requires explicit key deletion with DEL.
- Collection search. Filter the current page and press Enter to search up to ten subsequent pages, stopping at the first match. Continue or go back using the page controls. Search checks visible content, stops at truncation and may miss concurrent changes.
- Live metrics. Select Refresh every 5 s in instance metrics, then pause or close as needed. Memory, clients, hit rate and operations per second show the latest 30 samples scaled to individual peaks. Background tabs skip automatic requests. Switching databases clears trends.

Test a supported JDBC connection from the current node or choose an online executor in a Ratis cluster. Run the source or destination test to test the shared connection account. The result identifies the executor, role, revision and time. Browsing shows visible JDBC objects and bounded row previews. A direct Redis Streams connection can list stream names in the selected logical database using the saved destination account. The Redis account requires `INFO CLUSTER`, `SCAN`, `TYPE`, `XRANGE`, access to readable stream keys and `SELECT` when a database is specified. The browser returns names and never returns stream entries. Use **Check connections and objects** on the data flow to verify synchronization privileges separately.

In the structure browser, choose an enabled role and an online Ratis executor to page through catalogs, schemas, tables, columns and protocol metadata. The result identifies the collector and connection revision. The console serving your browser runs bounded business-row previews and needs access to the same endpoint.

The task wizard requires saved connections for the source, every destination and an external journal when selected. If a connection is missing, add it from the wizard and return to the same task draft. Oracle capture uses separate CDB and PDB references. The V1 managed request contains connection references and synchronization settings. Open the catalog browser beside a saved connection. Use a supported catalog object to fill the source scope, source table route, Kafka topic or Redis stream. Relational destination schema and table names can be entered directly.

Select **Grant status access** on the **Connections** page, choose an active console account, and enter up to 200 distinct saved connection IDs. The account's **Connections** page lists the authorized names, products, roles and available test observations. Address, username and credential fields remain in connection administration. Clear the list and save to revoke access. The console rejects updates based on an old access revision. Audit entries identify the actor, affected account or connection, outcome and saved revision digest.

Kafka topic browsing uses a saved destination role on a credential-free PLAINTEXT listener. The broker's `DESCRIBE` grants for that principal determine visible names. The browser filters internal topics and returns up to 50 names per page. [Kafka metadata authorization](https://github.com/apache/kafka/blob/3.9.2/core/src/main/scala/kafka/server/KafkaApis.scala#L1250-L1296)

A saved MySQL source uses one JDBC endpoint. For Group Replication, put the remaining `host:port` members in the source role and select that connection in the wizard. The pinned revision provides the same candidate list and credentials. Re-enter the connection credential when changing the member addresses. The JDBC `sslMode` also applies to binlog capture. `VERIFY_CA` and `VERIFY_IDENTITY` use the executor JVM trust store. Download **Export connection references** in the saved configuration editor and use the console **Import** action. The receiving registry must contain the referenced IDs and revisions.

### Connection catalog V1 API

An account with connection administration permission can use the following read-only endpoints. Catalog and relation requests pin a saved revision, enabled role `SOURCE` or `SINK`, and native object path. Ratis can route to an authorized online `executorNodeId`.

| HTTP path | Purpose |
| --- | --- |
| `GET /api/v1/connections` | Page through connections with `after` and `limit`. |
| `GET /api/v1/connections/{id}` | Read redacted connection details, roles and latest test. |
| `GET /api/v1/connections/{id}/catalog` | Browse by `catalog`, `schema` and `table`. Use returned `next` as the next request's `after`. |
| `GET /api/v1/connections/{id}/relation` | Read details in `format=NATIVE` or `format=POSTGRESQL`. |

MySQL, PostgreSQL, Oracle, SQL Server, openGauss and OceanBase MySQL tenants return native relation details. Responses identify the connection revision, executor and observation time. Use **View object details** to switch formats. MySQL and OceanBase requests omit `schema`, and the PostgreSQL format displays a synthetic `public` schema. Type projections flag mappings that require review.

The native catalog fixtures cover Oracle Free 23, SQL Server 2025 17.0.5065.9, and openGauss 7.0.0-RC3 in A compatibility mode. The openGauss catalog reads column comments, defaults, generated expressions, keys, constraints and index details. A role with column-only access sees its permitted columns. A view definition requires the view's owning role, and a referenced foreign-key table requires its own schema and table read grants. Identity details, on-update expressions and index key attributes are marked unavailable. The PostgreSQL format preserves openGauss physical type information, flags compatibility-dependent conversions and marks custom types without an established mapping. [openGauss catalog for defaults and generated expressions](https://docs.opengauss.org/en/docs/6.0.0-RC1-lite/docs/DataBaseReference/pg_attrdef.html)

To reproduce the openGauss catalog check, use a locally installed openGauss image and a JDK 21 runtime. The fixture starts a separate database and records the tested release, compatibility mode and artifact SHA-256.

```sh
python3 tests/connection-catalog-opengauss-native.py \
  --artifact runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar \
  --java java --output /tmp/rivomesh-opengauss-catalog.json
```

OceanBase CE 4.3.5.6 was verified in a MySQL user tenant. The check covers column comments, generated expressions, keys, check constraints, indexes, authorized view definitions and the PostgreSQL format. Use a locally installed CE image to reproduce it. [OceanBase MySQL compatibility](https://en.oceanbase.com/docs/common-oceanbase-database-10000000001228196)

```sh
python3 tests/oceanbase-permission-native.py --probe-only --verify-catalog \
  --artifact runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar \
  --java java --output /tmp/rivomesh-oceanbase-catalog.json
```

KingbaseES V009R001C001B0025 and GBase 8c V6 S1.3.0B19 were verified in PG mode with UTF-8 and their respective vendor JDBC drivers. Each catalog is tied to the connected database and its native schema names. Generated and identity metadata comes from the fields available in that product's catalog. The relation respects column grants, and reports unavailable foreign-key targets when the reader cannot see the referenced object. PostgreSQL format maps common built-in types and leaves custom domains for review. [KingbaseES dictionary](https://help.kingbase.com.cn/v9/admin/reference/ref-database-parameter/static-data-dictionary/catalogs-overview.html) · [GBase 8c compatibility modes](https://www.gbase.cn/community/post/4011)

```sh
python3 tests/kingbase-permission-review-native.py --product kingbase --verify-connection-catalog \
  --artifact runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar \
  --java "$(command -v java)" --driver "$RIVOMESH_KINGBASE_JDBC" --output /tmp/rivomesh-kingbase-catalog.json
python3 tests/kingbase-permission-review-native.py --product gbase8c --verify-connection-catalog \
  --artifact runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar \
  --java "$(command -v java)" --output /tmp/rivomesh-gbase8c-catalog.json
```

DM8 was verified in native compatibility mode with UTF-8, case-sensitive identifiers and the DM JDBC driver. The catalog shows the connected database and preserves native schema and object names. It reads comments, defaults, view definitions and allowed constraints and indexes through the reader's dictionary grants. Referenced foreign-key objects follow their own visibility. Generated expressions and identity attributes have explicit availability markers. PostgreSQL projections preserve decimal scale and flag character and temporal semantics for review. [DM8 dictionary queries](https://eco.dameng.com/document/dm/zh-cn/faq/faq-db-check)

```sh
python3 tests/connection-catalog-dm-native.py \
  --artifact runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar --driver "$RIVOMESH_DM_JDBC" \
  --java java --output /tmp/rivomesh-dm-catalog.json
```

GBase 8a 9.5.3.28.12 and GBase 8s V8.8 have separate read-only catalog profiles using their vendor JDBC drivers and the saved destination account. GBase 8a lists visible databases in the virtual cluster selected by `vcName`. Pass a database as `catalog` and omit `schema`. The PostgreSQL format displays a synthetic `public` schema. The native catalog includes authorized columns, comments, defaults, indexes such as `GLOBAL HASH`, and view definitions when allowed by `SHOW VIEW`. Distribution keys and relational constraints have availability markers. [GBase 8a catalog](https://www.gbase.cn/community/post/3385) · [GBase 8a JDBC download](https://www.gbase.cn/download/gbase-8a?category=DRIVER_PACKAGE)

GBase 8s scopes the catalog to the connected database and uses the object owner as `schema`. Direct, PUBLIC and active-role read grants determine visible objects and columns. Table readers can see ordinary indexes and permitted keys and constraints. View definitions require the owner or a database administrator. The catalog hides RivoMesh receipt objects and omits tables protected by label-based access control. PostgreSQL projections flag character and partial timestamp qualifiers for review. [GBase 8s catalog](https://docs.gbasedbt.com/gbase8s/sqr/ids_sqr_009.html)

```sh
python3 tests/connection-catalog-gbase-native.py \
  --artifact runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar --java java \
  --driver-8a "$RIVOMESH_GBASE8A_JDBC" --driver-8s "$RIVOMESH_GBASE8S_JDBC" \
  --output /tmp/rivomesh-gbase-catalog.json
```

Use one or both vendor JDBC paths. The fixture uses local ARM64 images and records the exact database build, image ID and artifact and driver hashes. It verified 8a `9.5.3.28.12509af275af` with JDBC `9.5.0.10-build1`, and 8s `GBase8sV8.8_AEE_3.6.3_3X2_1_783c8d` with JDBC artifact `3.6.3.32`. To enable the catalog on a deployed executor, install the corresponding JDBC driver in that executor's classpath.

### Connect to a database from Docker

Connection checks, browsing and synchronization all open the configured address from the RivoMesh executor. On a shared Docker network use the database service name and container port. On Docker Desktop use `host.docker.internal` and the published host port. For example, with openGauss published on port 5432, save `jdbc:postgresql://host.docker.internal:5432/postgres` as an **openGauss** connection. Use the actual database name and the credentials for that database. After changing an address, re-enter its credential and run the connection test. In multi-node deployments, ensure every eligible executor can resolve and reach the selected address.

If you see `CONNECTION_EXPLORER_NETWORK_UNAVAILABLE`, check which executor is browsing, DNS, the listening or published port and any firewall rules. `127.0.0.1` and `localhost` refer to the executor’s own network namespace. A profile mismatch after the address becomes reachable means the selected profile and the database identity need checking.

Choose **GaussDB** for both topologies. Run a connection test to see the observed server version and topology. The qualified standalone profile (507.0.T1 abb74b87, compatibility B) supports snapshot sources, MySQL destinations and external journals. Choose **Snapshot only** for a GaussDB source. For an external journal select a separate schema and use a different database from a GaussDB source. Existing saved connections keep their IDs and revisions. See the [V1 example](../../config/gaussdb-source-v1.yml).

### Distributed GaussDB connection catalog

In **Connections**, save the distributed GaussDB coordinator address, enable the destination role, and select **Browse structure**. Rivomesh verifies the Huawei kernel and the current coordinator. The catalog shows schemas, tables, views, and columns visible to the saved login in the connected database. Both formats show the distribution method, ordered distribution keys, and index classes. Column-level grants expose the authorized columns. Distribution keys and index details require table-level read access. The catalog labels distribution rules it cannot read or resolve. [Huawei distribution catalog](https://support.huaweicloud.com/intl/en-us/distributed-devg-v8-gaussdb/gaussdb-12-0980.html) · [Huawei index catalog](https://support.huaweicloud.com/eu/distributed-devg-v8-gaussdb/gaussdb-12-0944.html)

Use `GET /api/v1/connections/{id}/catalog` for paged browsing and `GET /api/v1/connections/{id}/relation` for detail. Send `role=SINK` and the saved connection `revision`. Relation detail also takes `catalog`, `schema`, `table`, and optional `format=POSTGRESQL`. `nativeAttributes.distribution` preserves the distribution rule. In `constraintsAndIndexes.indexes`, `kind` identifies ordinary indexes, GSIs, and partition indexes. The connection product API reports `connectionCatalogVerification=DOCUMENTATION_MODEL`. Index validity comes from the coordinator's catalog view.

The initial distributed GaussDB catalog uses Huawei documentation and the PostgreSQL catalog model for qualification. Repeat the checks on the actual CN/DN topology and compatibility mode to qualify privileges and live GSI state. This connection profile reads metadata. Use **Distributed GaussDB destination catalog** in the pipeline preflight to review the configured destination tables. Starting a write pipeline requires commercial acceptance. [Distributed destination review](gaussdb-index-policy.md#review-an-existing-distributed-destination)

Apache Doris 4.1.3 RC02 was verified through Connector/J against its internal catalog. Pass the database as `catalog`, omit `schema`, and use the saved target role. The relation lists Duplicate, Unique and Aggregate Key columns under `dorisKeys` with their own model. Transactional primary keys, generated expressions and secondary index attributes that Doris omits are marked unavailable. The view account needs the engine's `SHOW_VIEW_PRIV` to return the view definition. [Doris data models](https://doris.apache.org/docs/4.x/key-features/data-model/)

```sh
python3 tests/connection-catalog-doris-native.py \
  --artifact runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar \
  --java java --output /tmp/rivomesh-doris-catalog.json
```

HiveServer2 4.0.1 was verified with binary JDBC, password-backed SASL and SQL-standard authorization. The saved JDBC database is the catalog scope. Use a separate saved connection for each Hive database. Table listings check `DESCRIBE` permissions, and a page can be empty with a continuation when the role lacks access to objects examined on that page. Relation details include allowed fields, column and table comments, partition keys and permitted view definitions. Nullability, defaults, generated expressions, keys and indexes are marked unavailable where the Hive profile cannot verify them. The PostgreSQL format uses a synthetic `public` schema and marks collection and struct types for custom mapping. [Hive SQL-standard authorization](https://hive.apache.org/docs/latest/language/sql-standard-based-hive-authorization/)

```sh
python3 tests/connection-catalog-hive-native.py \
  --artifact runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar \
  --java java --output /tmp/rivomesh-hive-catalog.json
```

Supported connections are available in the data workspace according to user permissions. Leave both sync roles unchecked for workspace-only use. Both roles share one account. Register separate connections for different least-privilege accounts, even at the same address. openGauss and distributed GaussDB have separate connection profiles. The creation wizard can read the source catalog to preview destination column types and message shape.

When creating a task, select saved connections for its source and destinations. Each binding pins a connection ID, role and revision. For a stopped or paused task, use **Configuration & history** to preview and apply connection changes. Task identity, routes and management schemas must match the existing flow. A task starts using an updated connection revision after an operator adopts it. Copy flows across deployments with V1 task exports and credentials from the receiving environment.

For an existing task, register its current endpoints and connection credentials first. Open **Configuration & history**, select the saved source and destinations, and confirm that the preview shows the same synchronization identity and journal. Stop the Worker before saving if it is running. Start it again after saving and compare the source position and destination receipts. A legacy `GAUSS` target may bind an explicit `OPENGAUSS` connection at the exact existing JDBC address with a named database. RivoMesh verifies the engine and connection revision on preview and save.

When multiple tasks use the same connection, open **Apply credential revision to tasks** from that connection card. Save the new credential on the connection and select up to 20 stopped or fully paused tasks. After every selected task passes its review, the console submits each update and reports saved, queued or awaiting confirmation. **Check save results** reads the receipt for that request after a network interruption. Reopening identifies tasks whose current binding already points to the selected revision. Explicitly start or resume each task after verification.

In a flow check, **Observed** means the named privilege or read-only statement plan was accepted for the selected objects. Inspect each result for its scope and action. MySQL and SQL Server permission review leaves capture, business writes and receipt creation for a separate test. The openGauss PG profile checks grants in the business and management schemas. Other openGauss compatibility modes show an unconfirmed result for this inspection. Use an isolated flow to verify startup, a real commit and restart from the saved position.

When creating a task, select each destination product, connection and mappings in that order. The wizard generates stable destination IDs for receipts and recovery. Connection tests show the observed database version, and source roles can declare a version policy. MySQL can capture selected tables only. A PostgreSQL publication must match its selected tables exactly. Select existing destination databases or schemas from the live catalog, or type the name of an object to create. Messaging sources show product-specific start positions and consumer identities. Use the available resource catalog or enter a resource name and run preflight.

In the wizard, **Targets and journal → Advanced runtime settings** defaults to 1,000 rows per snapshot chunk, a 200 ms poll interval and a 2,000 ms retry interval. Review shows the effective values. MySQL and PostgreSQL destinations can use existing table structure. Other database destinations follow connector-specific creation rules, and messaging destinations have no table policy. **Configuration and history** shows the bound connection IDs. Maintain credentials in **Connections**, then preview and apply the new connection revision to the task.

Run preflight from **Review plan** to see **Verified**, **Blocked**, or **Pending verification** for the source, mapping and each destination. Expand the checks for evidence and remediation. Preflight reads metadata and checks account privileges on the reported node. Explicit Ratis placement runs preflight on the selected online executor. With automatic placement, the current node can provide a sample if it runs Workers. The assignment is decided when the task is saved. From a controller-only entry, select an online executor to run preflight.

Open **Configuration & history** to see the saved source scope, destination mappings, sync modes, table structure policies and configured start. See task status for current checkpoints. Open **Connection revisions** in task details to compare the task pins with the current connection revisions. After stopping or pausing the task, review a binding change and confirm the save separately. Follow the migration guidance when changing scope, routing or starting positions.

Use **Browse database objects** on a connection, or open the object picker while creating a task. Follow the database and schema path and use the filter to narrow the current page. In a multi-select picker, use the checkboxes and **Apply selection** to update the task. Use **Browse database structure** in an existing task to inspect live columns, indexes and constraints within its configured scope.

### SQL workspace

Open **Data workspace** from the sidebar or a saved connection. Search by connection name and select a database. The object tree distinguishes catalogs, schemas, tables, views, columns, indexes and constraints. Its filter searches loaded objects. Insert a quoted identifier by selecting a field, or select an index or constraint to open its details. Object properties show comments, defaults, generated expressions, keys and view definitions supplied by the database, with notices for unavailable or truncated metadata. Generate a SELECT, copy a qualified object name or copy view SQL. Ctrl/⌘ + Enter runs the selection or the full editor contents if nothing is selected.

Console administrators can execute SQL as the selected saved account. The database checks permission for queries, inserts, updates, deletes and DDL. The workspace uses the saved connection's transport settings. It opens a fresh session for each execution. Statements execute with the driver's default autocommit behavior. Use **Run SQL** or Ctrl/Command+Enter to run the selection or the editor contents. Results show a bounded row sample, affected rows or the database error. Audit events record the actor, connection ID and outcome without storing SQL or result rows.

A single SELECT without an outer row limit gets a default of 100 rows in the database dialect. The workspace keeps explicit pagination and the original SQL for statements whose query boundary it cannot safely identify. The editor retains your input. Result text and JSON show a short preview. Select a cell to read or copy the returned value. An individual value can return up to 16 Ki UTF-16 code units, subject to the result budget. The details dialog indicates when the value was clipped.

The database list comes from the server for the selected account. PostgreSQL, openGauss, GaussDB, Kingbase, GBase 8c, MySQL, OceanBase, GBase 8a, SQL Server, Doris and ClickHouse can discover multiple databases. The workspace starts in the server session's database when it appears in the list. Switching databases updates the tree and SQL execution scope. Switching accounts reloads the list. Oracle browses the saved service or PDB. Hive browses the database in the saved HiveServer2 connection. Objects and indexes follow the catalog coverage of each product. Connections that only offer an object catalog can use the workspace for browsing.

The object tree and database picker hide each product's known system databases, schemas and relations. GaussDB and openGauss hide system schemas such as `dbe_lob`, `dbe_sql` and `gql_temp`, while keeping names such as `public` and `dbe_reports` available for application data. The database continues to enforce the selected account's native SQL permissions. [Huawei GaussDB system schemas](https://support.huaweicloud.com/intl/en-us/distributed-ref-v10-gaussdb/gaussdb-08-1409.html)

ClickHouse uses the HTTP endpoint from the saved connection and runs unqualified names in the selected database. The result grid uses `JSONCompact`. If a response exceeds 2 MiB, narrow the query or add `LIMIT`. Hive uses the default database from the saved binary HiveServer2 JDBC URL. For either engine, a write can succeed without a result set or an affected row count. Each engine enforces its configured authorization.

### Column types in editable query results

The grid requires a verified full single-table result and a single integer primary key. Table structure, permissions and complete values are checked separately. Reaching the row limit still allows edits to complete rows in the result. Missing columns, clipped fields, binary placeholders and redaction prevent submission. The results panel identifies the unsupported column and driver type where available.

* PostgreSQL, ordinary Apache AGE tables, openGauss, KingbaseES, GBase 8c and GaussDB verify native type IDs for decimal, boolean, date/time, UUID, JSON, JSONB and text arrays.
* MySQL, MariaDB, Percona Server, PolarDB MySQL, TiDB and OceanBase accept signed integers, decimals, date/time, utf8mb4 text and recognized JSON within their version, collation, default and storage restrictions.
* H2, SQL Server, Oracle, Dameng, Db2, GBase 8s, Oscar, SAP HANA, Cloudberry and Greenplum use driver and product metadata for numeric, boolean, text and date/time bindings. Decimals travel as strings. A lossy conversion detected during read-back rolls the transaction back.

### Editing GaussDB query results

Select all columns of one ordinary table with a single integer primary key, for example `SELECT * FROM "business"."orders"`. An eligible empty result allows inserts. Existing rows allow updates and deletes. The preview binds the actual database. Approval and direct execution depend on account permissions. Execution rechecks the table definition and original row values.

Eligible layouts include distributed tables hashed on the primary key and centralized UStore row tables in B compatibility mode. Supported column types include `int1`, `int2`, `int4`, `int8`, `numeric`, `float8`, `bool`, `varchar`, `nvarchar2`, `bpchar`, `text`, `clob`, `date`, `time`, `timestamp`, `json`, `jsonb` and `text[]`. Results containing `bytea` remain read-only because a binary placeholder cannot verify the original bytes. Truncated values also prevent submission. Each batch allows up to 16 rows and 8 KiB of serialized changes, including original values.

### Read-only workspace queries

Grant Workspace read access on the selected connection to run restricted queries with its saved database login. No connection management or write grant, sync role or business schema is required. This applies to supported PostgreSQL, GaussDB, openGauss, MySQL and SQL Server connections with valid credentials, trust settings and database privileges.

MariaDB 11.4 and Percona Server 8.4 use connection permissions for queries and edits. Select all columns from one ordinary InnoDB table in the configured database. Use a single signed integer primary key. Other columns may include decimals, dates, times and utf8mb4 text. Submission requires visibility into physical table and trigger metadata.

On KingbaseES V9 in PG mode and GBase 8c V6, members with read access can query ordinary tables accessible to the saved login in the configured database. Use a single-host JDBC URL without extra parameters. This read path does not support TLS and will not downgrade configured TLS connections. It supports lowercase identifiers and boolean, integer, bigint and text columns. Try SELECT note FROM business.report WHERE id = ? with a bound parameter. Views, inheritance, tables with triggers and grid changes are excluded.

TiDB 8.5 follows the same connection permissions. Restricted reads use a transaction timestamp snapshot. Grid changes require a single clustered integer primary key and exclude partitions, secondary indexes, foreign keys, generated columns and auto-increment columns. Verification requires the creation job and cross-database foreign key visibility. Only existing global SELECT grants are recognized. Avoid expanding database privileges to enable editing. Query and preview again after a SQL node or schema change.

PostgreSQL, GaussDB and openGauss open the configured database by default. Members can switch to other non-template databases where the saved login has CONNECT privileges. The object browser and read-only SQL use the selected database. Restricted reads on MySQL and SQL Server continue to use the configured database.

Access includes supported tables and columns, including synchronization metadata. Check what the login can read before granting access. An existing independent profile still enforces its table, column and masking rules. A stale profile must be updated and never falls back to the saved login.

Members with only `WORKSPACE_READ` use the restricted query endpoint. PostgreSQL, GaussDB and openGauss accept a single SELECT such as

```sql
SELECT id FROM reports.rows ORDER BY id DESC LIMIT 1;
```

Qualify business tables with their schema. Every input must pass the connection profile checks. A star projects only supported columns in the profile. Masked columns return null and cannot participate in filters, joins, ordering, grouping or aggregates. Use AS to distinguish duplicate output names. Use lowercase identifiers with letters, digits and underscores, starting with a letter or underscore.

Supported constructs include literals, `?` parameters, comparisons, AND, OR, IN, BETWEEN, LIKE, IS NULL, DISTINCT, ORDER BY, LIMIT/OFFSET, JOIN ON, GROUP BY/HAVING, COUNT, SUM, AVG, MIN, MAX, nonrecursive CTEs and subqueries in FROM or IN. Other functions, locking reads and multiple statements are rejected. Prefer a dedicated read-only login. Other connectors retain their own grammars.

Set the JVM options on every executor and restart. Restricted JDBC queries default to 200 rows (1–1000) and a statement timeout of 3 seconds (1–60). Driver and database limits can be shorter.

```text
-Drivomesh.query.maxRows=200 -Drivomesh.query.timeoutSeconds=5
```

### Approved PostgreSQL data writes

Writes use the saved connection’s TLS mode and pin its revision. For `verify-ca` or `verify-full`, the executor needs access to the configured CA. Use a dedicated database login with `USAGE` on the application schema and `SELECT`, `INSERT` and `UPDATE` on the approved table. Grant PostgreSQL 17 writer privileges directly.

The first profile supports an ordinary UTF-8 heap table with a single signed `integer` or `bigint` primary key and up to eight explicitly listed fields. The allowed field types are `integer`, `bigint`, `boolean` and `text`. Use a table with only the primary-key index and no row policies, triggers, inherited relations, generated or default expressions, or additional constraints. The controller acquires a short table-level lock during verification and the write.

Select an authorized connection in **Approved data writes** on the **Data workspace** page. An administrator configures the writer login and table rules. Submit inserts or updates up to the profile’s row limit. Inserts supply all fields. Updates by primary key include the expected current value for each changed column. A different account with review permission approves the request. The proposer needs execute permission to run it before it expires. A new connection revision or writer profile requires a new request.

The audit log records the actors and outcomes of submission, approval and execution. The executor encrypts the writer profile and request contents in its local data directory. If the outcome of a database commit is unknown, check the affected records by primary key. RivoMesh marks the request **Outcome requires review** and prevents another execution of that request.

Existing PostgreSQL schema changes remain visible in **Change requests**.

### View historical metrics

Open **View metrics** from a task, destination subscription or node. Select a metric and a window of 1, 7 or 30 days. In a Ratis cluster, a task or subscription history request goes to its current owner. Administrators can also open an online node's own history from its node card, including voting-only members. The chart names the collector and marks unsampled hours as gaps. Samples from before a task move may still reside on the previous node. A node history request reports unavailable while that node is offline. Connection charts use the local collector.

In a node's **View metrics**, choose a Controller or Agent JVM metric, or view the Worker start and exit history for tasks executed on that node. In a task's **View metrics**, choose its Worker JVM metrics or start and exit history. Each JVM reports heap usage and limit, platform threads, cumulative GC and CPU time, and uptime. An installation with a combined Controller and executor records one management JVM under Controller. The chart shows the latest sample time and marks a series stale after three minutes without a sample.

Heap and journal sizes display units such as B, KiB, MiB and GiB. CPU, GC, uptime and acknowledgement durations scale to units such as milliseconds, seconds, minutes and hours. Each chart uses a single vertical-axis unit and each detail value displays its own unit. Cumulative CPU time measures processor use and can exceed process uptime when threads run in parallel.

Start and exit history includes attempts, failures, readiness, observed exits and restarts. Controller and Agent readiness means that the management endpoint started. Worker readiness means the capture stream opened. An automatic Worker restart is counted within its original assignment. A new executor records its own start attempt. Select an earlier Ratis assignment to see its records while the original node and directory remain reachable. A hard kill may leave an attempt without an observed exit. The local telemetry database retains 30 days. Each history page displays up to 50 recent events and includes totals for the selected window.

Ratis stores task and subscription backlog by owner assignment and journal generation. Charts label the current assignment, retained unbound samples and node-local delivery timing. Upgrade the entire Ratis membership before resuming service. Earlier development versions cannot read control records containing the new assignment field.

The same metrics panel lets operators select an earlier assignment and read backlog retained by its original node for the current journal generation. An offline collector or a replacement directory leaves a gap. The chart displays the selected assignment.

## Independent configurations

Place task YAML files in config/tasks and restart, or use the YAML import button/wizard. Paths resolve against platform.yml. Other directories are not scanned and external edits are not hot-reloaded.
Externally supplied tasks not yet edited in the console use private worker snapshots; external reload requires controller restart and identity validation. UI-created/edited tasks use private committed versions and a registry head. Task YAML/worker snapshots are repairable projections; editing them does not change configuration. ADMIN uses **Configuration & history** to preview/save/restore. See the [configuration handbook](configuration-editor.md).

Use unique jobIds and distinct replication client serverIds on the same physical topology. Configured destination business/metadata namespace overlap is rejected. Operators must also avoid overlapping physical destinations hidden behind aliases/VIPs. Invalid files are reported independently without blocking valid tasks.

| Setting | Default | Meaning |
|---|---:|---|
| maxTasks | 20 | Maximum loaded tasks |
| maxRunningTasks | 2 | Concurrent workers; others wait for capacity |
| workerHeapMiB | 256 | Maximum worker heap; additionally budget native memory, controller, and databases |
| controlThreads | 4 | Bound on checks/status/control concurrency |
| pollMillis | 3000 | Scheduler/status interval |
| autoStart | false | Initial intent for newly discovered files only; saved intent wins, UI creation always starts stopped |

Unexpected exits restart with backoff; after five exits CRASH_LOOP requires repair and Start/retry. Saved running tasks recreate workers after controller restart using target checkpoints. Changed identity/connection configurations are not silently substituted.

## Where to perform an operation

**Node registry** shows the operating mode, node cards and task observations. Expand **Technical details** for the node ID, Java runtime, CPU, artifact digest and cluster lease. Node timestamps use the browser time zone. **Accounts and grants**, **Security audit** and **Operations guide** open as separate pages. Leaving the accounts page clears unsaved credential fields.

Open **Operations guide** in the sidebar for task, access, recovery, offline migration and deployment instructions. Each topic links to the matching manuals packaged with this application. A Dameng or analytics maintenance hold opens the relevant topic from task details.

| Operation | Entry point |
| --- | --- |
| Register a database or broker, verify a role, browse its catalog or rotate credentials | **Connections**. Existing tasks adopt a new revision through **Apply credential revision to tasks** or **Configuration & history**. |
| Configure a task and inspect how data is mapped | In the creation wizard or **Configuration & history**, choose **Read source structure and preview mappings**. Use **Check connections and objects** after saving to inspect destination permissions and planned output. |
| Open an authorized pipeline from any Ratis entry or view its history | Open **Synchronization tasks → Registered cluster tasks**. Select a pipeline, or use **Find by exact task ID** and press Enter. Use **View metrics** in the pipeline or destination card and select an earlier assignment for samples recorded before a move. |
| Inspect installed database tables and indexes | Choose **Browse database structure** in task details. Select the source or database destination, database or schema, and table. The dialog shows the executor and observation time. Administrators can also browse through **Connections**. |
| Diagnose a stopped flow or repair a failed transaction | Open the task and use **Diagnostics** and the recovery controls for the affected source or destination. Available controls depend on the connector and failure stage. |
| Review or change membership, execution placement, and node configuration | **Nodes** and the task's **Ownership and execution** controls. Initial peer addresses, persistent storage and access to the initial setup code are prepared during deployment. |
| Change account, browser-session, or organization sign-in settings | **Accounts**. Ratis managed accounts expose **Organization sign-in configuration**. [Setup steps](../sdd/003-ratis-control/plan.en.md#configure-organization-login-and-recover-access) |
| Review access and administrative events | **Security audit**. Single-page export is available in the console. The audit guide describes streaming export and chain verification. [Audit guide](security-audit.md) |
| Download the saved task configuration | Select **Export V1 YAML** in task details. Before importing, configure the referenced environment variables on the execution node. |
| Add a supported changes-only destination to a stopped flow | Select **Add destination** in task details. Keep the original source, journal and destinations. Add one destination under `targets` in **Advanced JSON**, or import a prepared candidate, then review the starting point. The offline CLI is `add-target`. [Pipeline guide](pipeline.md) |
| Move tables for an existing pipeline | Open **Change table routing** in task details. Check the destination, journal and checkpoint requirements shown there. Review before applying, then check the operation receipt. [Table routing guide](pipeline.md) |
| Inspect legacy analytical objects or apply an offline migration | Stop the affected Workers and take backups before running the product-specific CLI. [ClickHouse](clickhouse.md) · [Doris](doris.md) · [Hive](hive.md) |

## Stop, pause, resume

- Stop local worker affects this controller's worker only; another deployed standby may take over.
- Shared pause persists PAUSED and invalidates owners on initialized tasks. Before initialization only local intent is paused, reported as LOCAL_PAUSED_NOT_INITIALIZED.
- Resume after repair is bound to an error generation and retries the original failed transaction. Old requests cannot clear newer failures; restart does not bypass pause.

No queues are deleted or GTIDs changed. Database administrators still repair source replication errors. Failed status reads show the last successful time and an explicit stale-data indication.
The workbench shows at most 100 tables/task with the total count; other tables continue syncing. Full table status remains available through CLI; paginated search will follow.

Task details show the Worker process and capture lease separately. `captureLeaseState` is `CLAIMED`, `EXPIRED`, or `UNCLAIMED` as observed using the journal's clock. The console shows an unknown lease when it cannot read fresh journal state. Consult the source failure stage and checkpoint to diagnose a Worker that is running while capture is stalled.

For remote troubleshooting, administrators can save JSON from **Diagnostics → Download diagnostics** or export history by time and destination. For blocked GaussDB DDL, record the error code, checkpoint and failure time. The bundle excludes raw replication logs and cannot establish that a transaction is safe to skip.

Open **Node registry → Cluster diagnostics** to inspect and download the same observations. Each reachable node provides up to 25 recent task events and up to 25 heartbeat and voter transitions since process start. Collection times vary. Status-only and unavailable nodes may have unobserved failures. Filter **Node logs** by task for earlier events. Downloads stay in the browser’s local download folder. Review and redact sensitive identifiers and addresses before sharing with AI.

An administrator can open **Diagnostics** from any management entry. The task timeline combines creation, connection checks, control receipts and capture events by time. The executor records when each table snapshot starts and reaches the journal, and when each destination finishes applying its snapshot. It also records capture failures, retries and **Capture recovered** when a Worker reenters the capture loop after a retry or restart. Each diagnostic stream keeps up to eight 64 KiB segments. Pages return up to 25 records using opaque cursors. Endpoint `GET /api/tasks/{id}/diagnostics?limit=20&after={cursor}` uses the existing authorization and owner-query limits. An unreachable executor makes the query unavailable. An expired cursor requires reopening the first page. Failure details include error codes, exit codes, SQLSTATE and driver error numbers where available. The raw Worker logs remain private.

In **Diagnostics**, choose source capture or a specific target. Filter by capture failure phase, target event and starting time. The view shows the execution node and log read time. The API applies `category` and `since` before paging. When `subscriptionId` is present, `category` is a target event type. Capture uses a failure phase. The browser converts the local start time to an ISO 8601 UTC instant.

The task **Data flow** shows source capture, the durable journal and each destination. The console briefly highlights a path when consecutive observations prove progress. Initial, caught-up and stale observations use a static display. Each destination labels its database commit, broker acknowledgment or materialization visibility receipt. The view identifies gaps, retries and blocked targets. Progress and state remain readable with reduced motion enabled.

Long dialogs keep their title and close control above the scrolling content. Primary actions for task creation, configuration revision and handoff stay in the footer. Keyboard navigation stays in the dialog, and Escape returns focus to its opener.

## Durable files and APIs

tasksDirectory stores configurations; dataDirectory/controller.json stores intent, revisions, and operation history using atomic replacement. A file lock permits one controller per directory; corrupt state is not silently reset. The runtime stores capture/snapshot artifacts/subscriber ACKs in LOCAL or EXTERNAL journals, transactional checkpoints with target business data, and confirmed message receipts in the journal. LOCAL uses dataDirectory/journals/pipelineId; use EXTERNAL for cross-host HA. Never delete a journal and continue from old target checkpoints.
dataDirectory/worker-configs holds the selected startup configurations and must receive the same credential protection as task files.

Configuration files may contain credentials and are written with mode 0600. Task status APIs omit passwords, raw JDBC URLs, row payloads and snapshot key values. ADMIN configuration APIs return editable documents with opaque references for credentials and credential-bearing URLs; ordinary credential-free URLs are visible. Protect directories/backups too. Worker logs rotate between two approximately 8 MiB files and are not served by the Web API.

| API | Purpose |
|---|---|
| GET /healthz, /readyz | Process probes without database side effects or authentication |
| GET /api/tasks | Sanitized tasks/status/load errors/operations |
| POST /api/tasks | Create stopped task using config object or yaml string |
| GET /api/tasks/{id} | Single-task view |
| POST /api/tasks/{id}/actions | START / STOP / PAUSE / RESUME / RESUME_TARGET / CHECK |
| GET /api/tasks/{id}/configuration, /configuration/history | ADMIN redacted configuration and revisions |
| POST /api/tasks/{id}/configuration/validate, /configuration/restore/validate | ADMIN preview edits or restore |
| PUT /api/tasks/{id}/configuration, POST .../configuration/restore | ADMIN commit/restore a new revision without reverting checkpoints |
| GET /api/capabilities | Implemented/partially verified/planned adapters |

Use Authorization: Bearer. Writes require JSON and X-Request-ID; actions carry expectedRevision and RESUME also global errorCount. RESUME_TARGET needs subscriptionId and its independent errorCount. Message pause can leave in-flight publication unconfirmed and does not establish a business cutover fence. HTTP 202 means accepted, with final results under operations. Identical request replays are idempotent. Retain 500 request receipts and 40 operations/task; old requests remain subject to revision checks. One pending operation per task.

## Browse live database structure

In the standalone or Ratis console, open a task as an administrator and choose
**Browse database structure**. Select a configured source or destination and its
database or schema. The table list is paginated. Open a table to see the observed
structure and refresh it. The view shows the execution node and read time.

The configured scope comes from the saved task revision. Live results come from
the database that the execution node reaches. JDBC reads columns, primary and
foreign keys, and indexes that the driver exposes. MySQL, PostgreSQL, SQL Server,
Oracle, Gauss, OceanBase MySQL mode, Kingbase, Dameng and GBase 8c and 8s also query
available check and unique constraints. The GBase 8s connector checks that the
connection uses the mapped database and filters RivoMesh's receipt tables. ClickHouse reports
columns, primary key columns and data-skipping indexes. Doris reports objects, columns and visible
user-defined indexes. Hive and GBase 8a currently report objects and columns. Messaging destinations show a protocol
notice. The view flags unavailable metadata sections.

Browsing uses the task's credentials and catalog permissions. Reload the task
before opening the browser again after configuration or authorization changes.
The page contains at most 20 objects and each detail section supports up to 256
entries for the selected table.
For GBase 8a or GBase 8s native definitions and PostgreSQL type projections,
open the saved connection's [catalog](#connection-catalog-v1-api).

## Docker

```sh
export RIVOMESH_TOKEN="$(openssl rand -hex 32)"
docker compose -f deploy/docker-compose.yml up -d --build
docker compose -f deploy/docker-compose.yml ps
docker compose -f deploy/docker-compose.yml logs --tail=100 -f rivomesh
```

Open http://127.0.0.1:8080 from the host. Compose publishes the port on loopback, runs as UID 10001 and allows 90 seconds to stop. Container task configurations are under `/app/data/tasks`. Control state, managed Worker logs and LOCAL journals are under `/app/data/controller`. Use database addresses reachable from inside the container.

```sh
task_id=sales-fanout
docker compose -f deploy/docker-compose.yml exec rivomesh \
  tail -n 100 "/app/data/controller/logs/${task_id}.log"
```

`docker compose -f deploy/docker-compose.yml stop` retains the data volume. Keep that volume and the task identity during upgrades. The `MAVEN_IMAGE` and `JAVA_IMAGE` build arguments can point to internal Temurin 21 images. For extra JDBC drivers, add the approved JARs to the internal deployment image and use `java -cp /app/rivomesh.jar:/app/jdbc/* io.github.rivomesh.Main` as the Java entry point with the existing application arguments. Review driver distribution terms before public distribution. [Compose configuration](../../deploy/docker-compose.yml) · [Release inventory](release-inventory.md)

## Linux service

### First manual installation

Prepare Eclipse Temurin 21 and the built JAR for the server architecture. Run the following from the repository root containing the deployment samples. Install the app in `/opt/rivomesh`, configuration in `/etc/rivomesh` and state in `/var/lib/rivomesh`.

```sh
/usr/bin/java -version
getent passwd rivomesh >/dev/null || sudo useradd --system --user-group \
  --home-dir /var/lib/rivomesh --shell /usr/sbin/nologin rivomesh
sudo install -d -m 0755 /opt/rivomesh
sudo install -d -m 0750 -o root -g rivomesh /etc/rivomesh
sudo install -d -m 0700 -o rivomesh -g rivomesh \
  /var/lib/rivomesh /var/lib/rivomesh/tasks /var/lib/rivomesh/controller
sudo install -m 0644 runtime/target/rivomesh-app-0.1.0-SNAPSHOT.jar /opt/rivomesh/rivomesh.jar
sudo install -m 0640 -o root -g rivomesh deploy/linux/platform.yml /etc/rivomesh/platform.yml
sudo install -m 0644 deploy/linux/rivomesh.service /etc/systemd/system/rivomesh.service
sudo touch /etc/rivomesh/platform.env
sudo chmod 0600 /etc/rivomesh/platform.env
sudoedit /etc/rivomesh/platform.env
```

Use one `NAME=value` per line in the environment file, including `RIVOMESH_TOKEN` and any variables referenced by the task YAML, such as `MYSQL_PASSWORD` and `POSTGRES_PASSWORD`. The sample unit uses `/usr/bin/java`. For another Temurin 21 path, reset `ExecStart=` in a systemd drop-in, then supply the full command with the absolute Java path. For external JDBC drivers, replace the `-jar` argument and its JAR with `-cp '/opt/rivomesh/rivomesh.jar:/opt/rivomesh/jdbc/*' io.github.rivomesh.Main` and keep `serve /etc/rivomesh/platform.yml`. Grant the service account read access to the drivers.

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now rivomesh
systemctl status rivomesh --no-pager
curl -fsS http://127.0.0.1:8080/healthz
curl -fsS http://127.0.0.1:8080/readyz
sudo journalctl -u rivomesh -n 100 -f
```

Loopback is the default listener. Connect from an administrator workstation with `ssh -N -L 8080:127.0.0.1:8080 operator@server`, or use an HTTPS proxy with `sessions.secureCookie: true` and a matching `sessions.publicOrigin`. Import task YAML through the console, or install a private file owned by the service account under `/var/lib/rivomesh/tasks` and restart to discover it. Maintain console-created tasks through the console.

### Logs, upgrades and recovery

- Use `sudo journalctl -u rivomesh --since '30 minutes ago'` for Controller output. Read the Worker with `sudo tail -n 100 /var/lib/rivomesh/controller/logs/<task-id>.log` and check `.log.1` for earlier output. Substitute the actual task ID before running the command.
- Before an upgrade, record the candidate checksum, intended task state and source coordinate. Back up the control directory, journals and destination receipts at a coordinated point. Run `sudo systemctl stop rivomesh`, install the new JAR and start the service. Run `daemon-reload` after unit changes. The process reloads platform settings and environment variables when restarted.
- Check `readyz`, then confirm the original task, snapshot IDs and receipts and watch the backlog drain. Before restoring a backup, reconcile the journal and business destination at the shared cut. [Recovery scenarios](reconciliation-workflow.md)

## Kubernetes: Helm and native manifests

### Workspace authorization upgrade

All connectors use the connection scopes granted to users and roles. Read, submit, approve and execute permissions apply without extra connection or data type switches. Approval alone does not grant data reads. Existing all-connection grants now cover supported resources that previously required activation. Review the affected roles. Cross-database write limits and database privileges still apply. Legacy switches no longer authorize access. Preview earlier drafts again if necessary.

Back up the cluster before upgrading. Interim builds stored `workspaceAccess` inside connection records. Older nodes cannot read those records until a current node saves them again. Standalone installations still use the inline form. Test backups and pending requests in isolation before rollback. Avoid deleting fields by hand.

Check the target cluster context, image registry and architecture, namespace and available StorageClass. Controller and Workers share the Pod memory budget. Defaults allow a 512 MiB Controller heap and two 256 MiB Worker heaps with a 2 GiB container limit. State under `/app/data` keeps task files, control state and LOCAL journals on the PVC.

Build and push to a registry reachable by the cluster.

```sh
image=registry.example/rivomesh:0.1.0-candidate
docker build -t "$image" .
docker push "$image"
```

For the first install, prepare a private `/private/rivomesh-token.env` file with one line, `token=your-private-token`. Reuse the same-named Secret if already provisioned.

```sh
kubectl config current-context
kubectl apply -f deploy/kubernetes/namespace.yaml
kubectl -n rivomesh create secret generic rivomesh-auth \
  --from-env-file=/private/rivomesh-token.env
```

### Option 1: Helm

The example uses an HTTPS entry point. Substitute the site registry, tag and browser origin. Set `persistence.storageClass` for a dedicated class or `persistence.existingClaim` for an existing claim.

```sh
helm upgrade --install rivomesh deploy/helm/rivomesh -n rivomesh \
  --set image.repository=registry.example/rivomesh \
  --set-string image.tag=0.1.0-candidate \
  --set-string sessions.publicOrigin=https://sync.example.com \
  --wait --timeout 5m
```

### Option 2: Apply YAML with kubectl

Copy the [native manifest](../../deploy/kubernetes/rivomesh.yaml) to a site file, shown below as `/private/rivomesh-site.yaml`. Change the Deployment's image and set the PVC's `storageClassName`, size or existing claim according to site storage. If using an existing PVC, omit the resource that creates a new claim. Set the ConfigMap's `sessions.publicOrigin` to the actual HTTPS entry point and inject the token from the same namespace's Secret. Use kubectl as the sole manager of these resources for this option.

```sh
kubectl -n rivomesh apply -f /private/rivomesh-site.yaml
kubectl -n rivomesh rollout status deployment/rivomesh --timeout=5m
```

### Access, logs and rollout checks

```sh
kubectl -n rivomesh get pods,pvc,svc
kubectl -n rivomesh logs deployment/rivomesh --tail=100
kubectl -n rivomesh port-forward service/rivomesh 8080:8080
```

Check `http://127.0.0.1:8080/healthz` and `/readyz` in another terminal. For an isolated test over plain HTTP, set `sessions.secureCookie=false` for that deployment (`secureCookie: false` in native YAML) and clear the HTTPS `publicOrigin`. Keep Secure Cookies at the HTTPS entry point. Import a task YAML through the console after deployment. File-backed tasks use `/app/data/tasks` on the writable data PVC. Use database addresses the Pod can reach. For task YAML password references, inject the matching variables into the execution Pod with Deployment `secretKeyRef` entries. For Helm, keep additional environment entries in a reusable rendered patch or site chart. When an Agent uses `workerSecretReferences`, grant each task its matching references.

```sh
task_id=sales-fanout
kubectl -n rivomesh exec deployment/rivomesh -- \
  tail -n 100 "/app/data/controller/logs/${task_id}.log"
```

If the Pod fails to start, inspect scheduling, image, Secret, PVC and probe events with `kubectl -n rivomesh describe pod <pod-name>`. If a container restarted inside the current Pod, use `kubectl -n rivomesh logs <pod-name> --previous`. Read managed Worker files on the execution Pod's persistent mount.

For Ratis StatefulSets, check the task details for the execution node and read its Pod's logs. If the task runs on `rivomesh-raft-1` from the plain Kubernetes Ratis manifest, use these commands for Controller output, the active Worker log and the previous rotated segment.

```sh
pod=rivomesh-raft-1
task_id=sales-fanout
kubectl -n rivomesh logs "$pod" --tail=100
kubectl -n rivomesh exec "$pod" -- tail -n 100 "/app/data/controller/logs/${task_id}.log"
kubectl -n rivomesh exec "$pod" -- tail -n 100 "/app/data/controller/logs/${task_id}.log.1"
```

`.log.1` appears after the first rotation. After a task changes owners, check both Pods for the time of the incident. See [local logging](local-development.md#read-and-configure-logs) for handling credentials and business data when saving diagnostics.

The standalone template uses one replica, Recreate and an RWO PVC. Retain the claim, task identity and external control or journal stores during upgrades. After changing a native ConfigMap or Secret, run `kubectl -n rivomesh rollout restart deployment/rivomesh`, wait for rollout and confirm the source coordinate advances. A Helm platform configuration change updates the configuration checksum on the Pod template. Multi-node deployments use separate releases, PVCs and `nodeId` values with the shared control store. Both Helm and native YAML have two-node Kubernetes v1.31.0 acceptance evidence. [Chart values](../../deploy/helm/rivomesh/values.yaml) · [Global control](global-control.md) · [Two-node acceptance](#two-node-live-verification)

## FAQ

**Does controller restart repeat the snapshot?** Matching task configuration/intact target state resumes existing checkpoints. Controller files do not replace target data/checkpoints.

**Can another node write after pause?** Shared pause uses the same task-row lock as business transactions, so old owners cannot commit new work after pause finishes. Before initialization, local pause has no global effect.

**Why is a task queued?** maxRunningTasks is reached. Stop another worker or adjust configuration/restart within hardware capacity.

**Why did resume fail?** The error generation changed, the target is unavailable, or configuration differs. Refresh/repair rather than editing checkpoints.

**Do these manifests run every planned target?** No. They deploy implemented functionality; planned adapters remain marked unavailable.

## Development verification

Maven verify runs unit and API tests. With Eclipse Temurin 21 LTS, `tests/matrix.sh` defaults to the standalone, asynchronous GTID failover and Group Replication profiles for MySQL 5.7.44, 8.0.46, 8.2.0 and 8.4.13.
Optionally run npm ci --prefix tests/ui --ignore-scripts and npm test --prefix tests/ui for the actual HTML/JavaScript DOM interactions. Node is a development-test dependency only, not a service requirement.
After building, python3 tests/deployment-check.py --image rivomesh:0.1.0-SNAPSHOT checks Helm/native parity, nonroot image, authentication, file permissions, request replay, and volume recovery. It removes only its own containers/volumes and never deploys into user Kubernetes clusters.
A Chrome smoke test opens the real console, signs in with the keyboard, verifies session restoration after reload and checks the accessible diagnostics dialog and mobile viewport. Broader workflows and browsers have separate acceptance. [Browser record](../verification/README.md#worker-diagnostic-events-and-chrome-smoke)

The console uses the Rivomesh website wordmark and its light and dark palettes. It follows the browser's system preference until you choose an appearance with the moon or sun control in the navigation. Your browser remembers that choice. Keyboard users can use the first link, **Skip to main content**, to bypass navigation.

## Individual access roles

Use [platform-rbac.yml](../../config/platform-rbac.yml) instead of the shared-token example, set its three token environment variables, then run `java -jar rivomesh-app-0.1.0-SNAPSHOT.jar serve config/platform-rbac.yml`. Each token must be distinct printable ASCII, 24–4096 characters; unresolved environment references are rejected. At most 32 configured users are accepted, with unique IDs and at least one ADMIN. Tokens are not passwords. Browser sign-in exchanges the token for a revocable short-lived session that survives reload; see [sessions, HTTPS/CSRF and sign-out](browser-sessions.md).

| Role | Read tasks/status/catalog | Check/start/stop/pause/resume existing tasks | Create/import | Read/edit configuration and revisions |
|---|---|---|---|---|
| VIEWER | Yes | No | No | No |
| OPERATOR | Yes | Yes | No | No |
| ADMIN | Yes | Yes | Yes | Yes |

Roles determine actions; `users[].taskIds` can restrict VIEWER/OPERATOR to exact tasks. Omission preserves deployment-wide access, an empty array grants no tasks, and ADMIN is deployment-wide. See [task grants and revocation](task-authorization.md). OPERATOR is restricted to CHECK, START, STOP, PAUSE, RESUME and RESUME_TARGET; unknown future actions require ADMIN until explicitly authorized. The API rejects forbidden requests before reading a mutation body or invoking the task service. UI buttons reflect those permissions, but the server remains the enforcement boundary.

`GET /api/session` returns the current identity, role, permissions and task scope, never tokens or other accounts. The console refreshes permissions and clears drafts on logout/auth loss; stale responses cannot clear a new login. Default CONFIG uses startup identities. After explicit managed activation, the durable directory is authoritative and restart/configuration changes do not overwrite managed grants. ADMIN account UI/API, rotation and offline recovery are documented in [accounts](account-management.md).

In CONFIG bootstrap mode, `authToken` represents the `legacy-admin` administrator. Omit it when using only individual accounts. Each account uses distinct credentials. After managed activation, the durable directory controls grants and credential rotation. Configure session lifetime, organization sign-in, and audit archives for the deployment profile. [Browser sessions](browser-sessions.md) · [Organization sign-in](oidc-login.md) · [Security audit](security-audit.md)

For Linux use the selected platform file in the existing service command/environment. For Docker or native Kubernetes mount it as the platform configuration and inject the referenced tokens through the deployment secret/environment mechanism. The default Helm/native profile keeps the backward-compatible shared token. For individual roles use the example below; neither profile embeds token values. Do not put literal tokens in committed values or exported diagnostic bundles.

For Helm roles, provision Secret `rivomesh-accounts` with distinct `admin-token`, `operator-token`, `viewer-token` keys, then use `helm upgrade --install rivomesh deploy/helm/rivomesh -n rivomesh -f deploy/helm/rivomesh/values-rbac.yaml`. For manual YAML use `deploy/kubernetes/rivomesh-rbac.yaml` instead of the default manifest; choose one manager/profile for the same resources. Both native files are rendered from the Chart and checked for parity. Custom users use `auth.users: [{id, role, secretRef: {name, key}}]`, with `auth.legacyTokenEnabled: false` to disable shared access. At least one ADMIN is required. Duplicate IDs/Secret keys, invalid roles and literal `token` values are rejected during rendering; different Secret keys with equal actual credentials are rejected by the application at startup.

For CONFIG/bootstrap identity only, Secret environment values are read at startup; updating a Secret requires a controlled rollout. Managed identities must instead be rotated through account UI/API. To omit bootstrap credentials use accessMode: MANAGED with matching initialized controller/audit storage; see [accounts](account-management.md).

New configurations created through HTTP record `createdBy`, `createdRole`, `createdAt`. Task operations record the authenticated `actorId` and `actorRole`, including their asynchronous outcome, and retain them across controller restart. The server supplies these fields; request-body identity fields cannot impersonate another account. New idempotency receipts also bind the request ID to that identity/role: matching identity replay is idempotent, another identity receives `REQUEST_IDENTITY_CHANGED`. Older receipts without attribution retain their compatibility behavior; old records and direct filesystem/internal API changes are not assigned an invented identity.

This is bounded operational history: 40 operations per task and 500 request receipts in the controller registry; the UI displays the most recent eight operations. The independent global store records denied API/security events and asynchronous outcomes, with integrity checks, retention, export and an audit screen; see the [security audit handbook](security-audit.md). External immutable anchors remain unfinished.


ClickHouse targets use native versioned materialization and FINAL query views;
transactions can become visible in separate row batches. The wizard defaults to
non-unique skipping-index conversion. After **Check**, expand **Check results and
operation details** in task history to review `clickhouseIndexPlans`, including
unsupported indexes and lost uniqueness/order/global-routing guarantees. YAML
import supports explicit `clickhouse.secondaryIndexes: NONE` for earlier data-only
tasks; omitting the new field retains NONE automatically. See the [ClickHouse handbook](clickhouse.md) before changing profiles.


The Doris wizard configures SQL/Stream Load HTTP origins, redirect allowlist, replicas/buckets and index policy. Default3 replicas; one-BE tests explicitly select1. Expand `dorisIndexPlans` in check results. Pause leaves materialization in flight unconfirmed, not a cutover barrier. Initial identity checks require a Doris ADMIN account; see the [Doris handbook](doris.md).

Optional protocol5 adds administrator evidence creation,raw/normalized pages and typed image review. See [review operations](failure-review.md) for activation/upgrade and deployment profiles. Default legacy profiles do not upgrade automatically;manual skip,compensation and gaps remain open.

### Two-node live verification

The same ARM64 build passed Helm and native YAML on two-node Kubernetes v1.31.0. Each format verified cookie login after refresh, initial delivery, remount of the same RWO CSI volume, incremental recovery, configuration rollout and Secret rotation. The node-local profile uses `hostpath.csi.k8s.io`. The shared NFS CSI profile also verified a replacement application image and same-claim relocation to another live node without resnapshot or manual START.

Load the candidate image on every node of a disposable cluster and enable `csi-hostpath-driver`. The runner creates and deletes namespaces with unique names.

```sh
python3 tests/kubernetes-csi-runtime.py --context rivomesh-test \
  --image rivomesh:0.1.0-SNAPSHOT --output target/kubernetes-proof
```

For the shared volume profile, provide a StorageClass that can attach a ReadWriteOnce volume to either node sequentially. Load both images on every node. The isolated [NFS fixture](../../tests/kubernetes-nfs-fixture.yaml) uses a Ganesha service and temporary storage. Install the [NFS CSI driver](https://github.com/kubernetes-csi/csi-driver-nfs) and create a StorageClass with provisioner `nfs.csi.k8s.io`, the Service ClusterIP as `parameters.server`, `parameters.share: /` and the tested mount option `nfsvers=4.0`.

```sh
python3 tests/kubernetes-csi-runtime.py --context rivomesh-test \
  --storage-class rivomesh-shared --csi-driver nfs.csi.k8s.io \
  --image rivomesh:before --upgrade-image rivomesh:after --cross-node \
  --output target/kubernetes-shared-proof
```

For a planned move, confirm the old Pod has exited before attaching its claim on the new node. Keep the claim UID, PV backing volume and application configuration. Verify the original snapshot ID, a newer lease and incremental delivery before declaring recovery. An external journal can fence concurrent Workers. Agent handoff to a different private directory has separate requirements.

See the [verification record](../verification/README.md#lg-06-live-kubernetes-rwo-csi).

The worker-outage profile stops a worker in a disposable Minikube cluster while the database remains on the control plane. CDC resumes with the same volume and a newer lease when the worker returns. Add `--worker-outage-node <test worker>` to run the native YAML outage profile.

### Java 21 deployment

The Docker build defaults to the Temurin 21 Maven image and the Temurin 21 JRE. Helm and native Kubernetes use the built application image. For Linux, confirm that the service's Java executable reports Java 21. For a rolling application update, keep one management entry available and follow the durable task checkpoints and owner lease through each replacement. Record the deployed image digest, Java version and application SHA in the deployment evidence.

Before replacing a Java 21 application image, record the exact JAR and image IDs, confirm the old version's intended task state and take consistent backups of the Agent directory, control store and external journal where used. Keep the same persistent volume on a rolling restart. If restoration is necessary, stop writers, restore a coordinated point and reconcile target-native receipts before restarting from the saved position. A prior development-format application is outside the first-release rollback scope. [Live evidence](../verification/README.md#java-21-exact-release-candidate)

### Mounted file schema

Select a CSV or Parquet file, choose **View schema**, then run the query. To continue, use `DESCRIBE "orders" OFFSET 32 VERSION <sha256>` with the 64 hexadecimal digits from the previous page. Restart from the first page if the file changes. VERSION applies only to this schema request. CSV requires the optional plugin. Row groups apply only to Parquet.

Flat mounts group files named like `orders__part_east.csv` and `orders__part_west.csv`. Choose **View partitions** on a member and run `SHOW PARTITIONS FROM "orders__part_east"`. Omit the extension. OFFSET is supported. Parquet follows the same convention. Only visible members in the current mount are listed.

Choose **Watch metrics** on a message directory with metrics to refresh its first page every 10 seconds. Hiding the page, going offline or a failed request stops observation. Stopping the view leaves remote jobs and consumer positions unchanged.

### Full and incremental synchronization for MySQL-compatible products

All five products support JDBC snapshots and destinations. Percona Server 8.4 and PolarDB MySQL 8.0 use GTID capture on a primary with ROW logging, FULL images and a separate journal server. Managed PolarDB qualification is pending.

MariaDB, OceanBase MySQL mode and TiDB default to snapshot only. For snapshot plus incremental, select one database and one primary-key table. Every writer must first lock and increment the table counter, then write business rows and complete images in the same transaction. Unlogged changes are invisible. Use snapshot only if any writer cannot participate.

Use a lowercase table name starting with a letter, up to 57 lowercase letters, digits or underscores. Reserve rm_cdc_ table and _rm_ column prefixes. Initialize while writes are paused. Use transactional tables and mirror all business columns by name and type. This example assumes orders(id BIGINT PRIMARY KEY,n BIGINT NOT NULL).

```sql
CREATE TABLE rm_cdc_head(table_name VARCHAR(64) PRIMARY KEY, epoch VARCHAR(64) NOT NULL, last_seq BIGINT NOT NULL);
CREATE TABLE rm_cdc_orders(
  _rm_epoch VARCHAR(64) NOT NULL, _rm_seq BIGINT NOT NULL,
  _rm_ordinal INT NOT NULL, _rm_side VARCHAR(2) NOT NULL, _rm_count INT NOT NULL,
  id BIGINT NOT NULL, n BIGINT NOT NULL,
  PRIMARY KEY(_rm_epoch,_rm_seq,_rm_ordinal,_rm_side)
);
INSERT INTO rm_cdc_head VALUES ('orders','run1',0);
START TRANSACTION;
UPDATE rm_cdc_head SET last_seq=last_seq+1 WHERE table_name='orders';
INSERT INTO orders VALUES (1,10);
INSERT INTO rm_cdc_orders SELECT epoch,last_seq,1,'I',1,id,n
FROM rm_cdc_head CROSS JOIN orders WHERE table_name='orders' AND id=1;
COMMIT;
```

Roll back unless each of the three writes affects exactly one row. Increment the sequence once per transaction without gaps. Repeat the operation count in _rm_count and number operations from 1 in _rm_ordinal. Record I after insert, D before delete, and U0 before and U1 after update with the same ordinal. Keep the epoch stable and retain immutable records. Gaps stop capture. Rebuild with a new epoch and a fresh snapshot.

### Transactional outbox for other JDBC sources

KingbaseES, GBase 8c, GBase 8s, DM, Oscar, Db2, H2 and SAP HANA use the preceding outbox protocol for incremental sources. Snapshot only remains the default. Select a single primary-key base table in one schema. Create both outbox tables in that schema and store the exact catalog name in table_name. Reserve the rm_cdc_ table and _rm_ column prefixes. Changes omitted by a writer cannot be recovered. Retain records until all tasks and recovery points have advanced past them. Verify isolation, driver behavior and type mappings in a disposable schema before rollout.

KingbaseES and GBase 8c also support explicit logical capture. Dedicate a UTF-8 PG-mode database to one ordinary primary-key table with lowercase ASCII identifiers and int4 or varchar columns. After grants and REPLICA IDENTITY FULL, create a persistent logical slot for one consumer. Set the worker JVM property and select the matching task route below. The baseline briefly requires a shared lock. Monitor retained WAL. Exclude other table writes, DDL and TRUNCATE. Recheck the baseline after timeline changes or a slot ahead of the checkpoint.

- `-Drivomesh.logical.<source.clusterId>.slot=fixture`
- KingbaseES V009R001C001B0025 · decoderbufs · `source.captureRouteId=KINGBASE_DECODERBUFS_V1`
- GBase 8c V6 S1.3.0B19 · mppdb_decoding · `source.captureRouteId=GBASE8C_MPPDB_V1`


- Uppercase names are allowed. For a catalog table ORDERS, create the image table as "rm_cdc_ORDERS" with double quotes. Use default identifier folding for rm_cdc_head and protocol columns. Match business column case, types and precision exactly.
- GBase 8s requires a logged database and an owner login for all three tables. Avoid duplicate outbox names under other owners.
- These readers use application change records. Oracle keeps its existing Flashback and LogMiner positions.


### Oscar and SAP HANA replication limits

The [isolated Oscar V8.0.251217 system CDC test](../sdd/021-interactive-workspace/capture-5473d858/README.md) covers a quiesced snapshot, reverse commit order, simultaneous key and value updates, and interrupted delivery. A key-only update can be absent from the feed. The reader stops if the reconstructed state differs from the source. It requires a table share lock and full feed retention. The task wizard still uses the transactional outbox for Oscar.

Select explicit business tables on the primary and a PostgreSQL destination. Incremental reads follow the transactional outbox contract above. Oscar requires access to v$database and system catalogs. Destinations accept MySQL or PostgreSQL sources with new tables and receipts in a dedicated schema. Use snapshot or snapshot plus incremental mode. Only ordinary scalars and bounded strings are supported. Existing table reuse, incremental-only mode, foreign keys and triggers are unavailable.

Use jdbc:oscar://host:2003/OSRDB or the SAP HANA tenant port, for example jdbc:sap://host:30015/?encrypt=true. Install the vendor driver on each execution node. Verified Oscar 7.0.8 ARM64, 8.0.251217 AMD64 and single-tenant SAP HANA Express 2.00.089.06 with ngdbc 2.25.9. Use the tenant SQL port. Native tests covered HANA row and column SQL operations, snapshots, outbox capture and destination recovery. Qualify other versions and topologies separately.

### Greenplum, Apache Cloudberry and Apache HBase replication

Greenplum and Apache Cloudberry accept full and incremental JDBC writes. Sources default to snapshots. For one-table incremental capture, use TRANSACTIONAL_OUTBOX_V1 as described above. Align distribution keys with unique keys and commit every image with its business transaction. Unlogged changes are invisible. Greenplum 6.25.3 passed integration tests. Cloudberry incremental qualification remains pending.

Pause writes during HBase Stargate snapshots. For HBASE_ORDERED_FEED_V1 create rm_cdc_<table> in the same namespace with family rm. One producer writes UTF-8 JSON into rm:data. Initialize head with `{"epoch":"run","sequence":0}`. Publish immutable records such as run-1 before advancing head. Example payload follows.

```json
{"epoch":"run","sequence":1,"row_key":"aw==","before":null,"after":[{"column_base64":"Zjp4","value_base64":"AQ==","timestamp":1714000000000}]}
```

Use null before inserts and after deletes, and complete images for updates. The producer owns consistency and recovery. Gaps, epoch changes and regressions stop capture. The application mode reads no WAL. Alternatively use the [single-region WAL plugin](../../connectors/products/nosql/hbase/README.md) with global replication, one version and no TTL. Pause writers through seeding and snapshot completion. Never run both producers for one feed.

HBase targets accept PostgreSQL snapshots and optional incremental delivery. Incremental mode requires primary keys and full row images. Live Put and Delete operations may expose intermediate state. Read sealed version batches for committed results. Precreate a dedicated rm_ table per lowercase source table with only the rm family, no expiration and one writer. The rm:data cells contain schema, ordered row values (256 KiB maximum per encoded row), receipts and a final seal. Consume only verified snapshots with a -seal record. No business column families are updated in place.

### Redis PSYNC capture for dedicated instances

Automatic selection keeps the published feed `rm_feed_redis_strings`. For native replication, set `source.captureRouteId=REDIS_PSYNC_V1` on a new task. Use a dedicated standalone Redis 7.4 primary with string keys in DB 0 only. PSYNC reads the whole instance. The account needs INFO, PSYNC and REPLCONF. The RDB must include a length and checksum. Use rediss remotely. Cleartext is limited to 127.0.0.1.

For source.clusterId sample, set these JVM options on the execution node. Match the task endpoint exactly.

```text
-Drivomesh.psync.sample.endpoint=rediss://redis.example.org:6379/0
-Drivomesh.psync.sample.directory=/var/lib/rivomesh/psync/sample
```

Pre-create the directory with mode 0700 on an encrypted persistent volume. Images contain recoverable values. Move the journal and state together. Clean up retained baselines and orphaned files after retiring the task. Establish a new baseline after a replication ID change, history gap or state loss. See the [capture record](../sdd/021-interactive-workspace/native-capture.md) for command and size limits.

### Apache AGE logical replication

Automatic selection retains public.rm_graph_feed. For PostgreSQL 16 with AGE 1.6.0 and UTF8, select `source.captureRouteId=AGE_PGOUTPUT_V1` on a new task from one fixed graph to PostgreSQL. Enable logical replication. The account must be able to inspect database identity, read and briefly lock all label tables, and read and advance a dedicated logical slot.

1. Set REPLICA IDENTITY FULL on every graph label table, including the default vertex and edge tables. Create a publication listing exactly these tables individually with ONLY. Include all columns, rows and operations. Keep labels and publication definitions fixed.
2. Create a persistent pgoutput slot exclusively for this task. For source.clusterId sample, set `-Drivomesh.age.sample.slot=age_reader` and `-Drivomesh.age.sample.publication=age_labels` on the execution node, substituting the actual names.
3. Pinning the initial snapshot briefly blocks graph writes. Monitor retained WAL, especially on idle graphs. Timeline changes, history gaps, schema changes or unsupported events stop capture. Investigate before starting with a fresh slot and baseline. Never advance the slot manually to skip errors.

Only fixed graphs with fully decodable JSON properties are covered. See the [logical replication record](../sdd/021-interactive-workspace/native-capture.md) for limits and tests.
