# OpenSearch snapshot provider

The provider keeps the existing `OPENSEARCH` product identifier and V1 task configuration. It supports OpenSearch 2.19.x as a snapshot source with a PostgreSQL target and as a snapshot target with a PostgreSQL source. A source configuration selects concrete indexes in the `indices` namespace. Their native index UUIDs are part of the source identity. The source exposes each document as `doc_id` and `document`.

A target receives tables keyed by `doc_id` with a non-null JSON `document` column. After all parts are written, it write-blocks the physical index, verifies the exact document count and publishes the read alias `<prefix>__<table>`. Keep the physical index and its `rivo-os-<prefix>-receipts` index to resume against the original journal. Both local H2 and external PostgreSQL journals are supported for this snapshot profile.

## Build and load

Use JDK 21 and the matching public connector API version. From the repository root, install the API and build the independent provider.

```sh
mvn -pl connector-api -am install
mvn -f connectors/products/search/opensearch/pom.xml package
```

The default distribution packages the provider. If you build the runtime with `-Drivomesh.nativeSnapshot.external=true`, add the standalone JAR to the Controller, Agent and Worker classpaths wherever OpenSearch tasks are configured or run. For a command-line preflight, put both JARs on the classpath.

```sh
java -cp rivomesh-app.jar:rivomesh-opensearch-snapshot-provider-0.1.0-SNAPSHOT.jar \
  io.github.rivomesh.Main check task.yaml
```

## Verify replay on native services

The [native fixture](../../../../tests/opensearch/verify-snapshot-provider.py) starts isolated OpenSearch 2.19.3 and PostgreSQL 17.12 containers. It interrupts the previous runtime at the retained source snapshot and at two target receipt boundaries, then starts the new runtime against the same journal and physical indexes. It also checks fresh native capture, target publication and bounded workspace operations.

```sh
python3 tests/opensearch/verify-snapshot-provider.py \
  --java /path/to/jdk-21/bin/java \
  --legacy /path/to/pre-provider-rivomesh-app.jar \
  --candidate /path/to/current-rivomesh-app.jar \
  --output target/opensearch-provider-proof
```

For an external assembly, pass the runtime archive and the standalone provider archive as two `--candidate` arguments.

### Search workspace

The search browser exposes an index and alias directory, document search, field mappings, alias resolution, cluster health and concrete-index statistics. Run `{"operation":"health"}` or `{"operation":"stats","index":"orders"}`. The latter reads Lucene document counts, store bytes, indexing and query counters. These totals need monitoring permissions and do not represent a time series or a count of visible application documents.

Elasticsearch workspaces accept compatible 7.x and 8.x REST roots. Replication keeps its own 8.17 checks. Elasticsearch document changes use the existing submit, approve and direct-execution grants. Enter a concrete index and ID such as `orders/123`. Leave the original empty to create. Load the original before replacing the entire source or deleting. Preview checks the current source, index UUID and document version. Execution uses create-only semantics or the captured sequence number and primary term. Re-read before creating a new plan after a conflict. Check the actual document before retrying any ambiguous outcome.

This editor handles one JSON object at a time. It excludes aliases, required custom routing, private export indexes and change feeds. The existing connector index grammar applies, and document IDs are limited to 1–128 ASCII letters, digits, underscores and hyphens. The editor must load a complete source for replacement or deletion. Avoid concurrent index administration, since Elasticsearch document writes cannot atomically assert the index UUID. The isolated fixture tests Elasticsearch 8.17.4. Other versions require individual verification. OpenSearch has no document write form in this implementation.

### Filtering and diagnostics

Click an index, then enter a field and an exact value. Quote numeric-looking text to preserve its string type. The time picker uses browser local time, converts to epoch milliseconds and excludes the end time. Choose a sortable field such as a keyword or date. Pagination repeats the last executed query against live data and accepts offsets through 1000. Concurrent indexing or a refresh may change page boundaries.

```json
{"operation":"search","index":"orders","term":{"status.keyword":"active"},"range":{"@timestamp":{"gte":1704067200000,"lt":1704153600000}},"sort":{"@timestamp":"desc"},"size":20,"from":0}
```

Use `{"operation":"indices","after":"orders"}` for the next alphabetic page, `{"operation":"nodes"}` for current node metrics and `{"operation":"shards","index":"orders"}` for shard allocation. Storage values are bytes. Monitoring APIs may require extra privileges on the server.

### Editing a document search

Select an index and choose **Insert DSL** to put the current filters in an empty editor. The editor accepts a single GET or POST search request for a concrete name. For example, the following request searches a keyword field.

```http
GET /orders/_search
{
  "size": 20,
  "query": {"term": {"status.keyword": "active"}},
  "sort": [{"created": "desc"}]
}
```

The console translates this syntax into a structured workspace read. Supported query clauses are match_all, term, range and a bool.filter array with at most one term and one range. Sort by one field only. Arbitrary endpoints, scripts and multiple requests are unavailable. Start typing GET for a template. Field suggestions use names from the selected index's current results and optionally its mapping.

Choose page fields to project nested properties locally. Missing fields show a dash. The chooser lists at most 200 paths, up to eight levels deep. Projection leaves the original result and CSV export unchanged. Switch to the tree view to expand nested objects. Number formatting preserves the tokens returned to the browser where supported. If parsing would lose precision, older browsers keep the original text.

### Aggregations and index monitoring

Select an index and expand **Aggregations**. The current term and time filters apply across matching documents, independently of table pagination and sort. Top values accepts a keyword or other aggregatable field and requests up to 20 buckets. Distributed counts may be approximate. Numeric stats returns count, min, max, average and sum. Timeline uses the selected time field and splits the local start and end into at most 20 equal ranges, displayed in UTC. Each range includes its start and excludes its end. A multivalued document may occur in more than one bucket.

The same operations are available in the structured query editor.

```json
{"operation":"aggregate","kind":"terms","field":"status.keyword","index":"orders"}
```

```json
{"operation":"aggregate","kind":"stats","field":"price","index":"orders","term":{"status.keyword":"paid"}}
```

```json
{"operation":"aggregate","kind":"timeline","field":"@timestamp","index":"orders","range":{"@timestamp":{"gte":1704067200000,"lt":1704153600000}}}
```

**Index monitoring** uses the existing concrete index stats request. It keeps up to 20 samples in memory for the current panel. Press Sample or enable a 15-second interval. Closing the panel stops sampling. Query and indexing rates use adjacent samples and skip counter decreases. These are shard operation rates, not application request throughput. This feature does not query historical monitoring indices.
