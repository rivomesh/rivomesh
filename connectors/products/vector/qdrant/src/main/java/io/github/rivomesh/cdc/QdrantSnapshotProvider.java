package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.ConnectorCapability;
import io.github.rivomesh.api.NativeSnapshotProvider;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static java.util.Map.entry;

/** Qdrant's native dense-vector snapshot and alias publication profile. */
public final class QdrantSnapshotProvider implements NativeSnapshotProvider {
    private static final Profile PROFILE = new Profile("QDRANT", "qdrant-snapshot-v1", "QDRANT", "QDRANT COLLECTION", Workspace.QUERY);
    private static final int CELL_LIMIT = 8_192;

    @Override public Profile profile() { return PROFILE; }

    @Override public String peerProduct(ConnectorCapability.Role role) { return "POSTGRESQL"; }

    @Override public ConsoleBrand consoleBrand() {
        return new ConsoleBrand("Qdrant", "VECTOR", "https://qdrant.tech/", "META-INF/rivomesh/qdrant.png", true);
    }

    @Override public List<IntegerTargetOption> integerTargetOptions() {
        return List.of(new IntegerTargetOption("vectorDimensions", 1, QdrantHttp.MAX_DIMENSIONS,
                new LocalizedText("向量维度（1–4096）", "Vector dimensions (1–4096)")));
    }

    @Override public ConsoleHints consoleHints() {
        return new ConsoleHints("https://qdrant.example:6333", List.of("http://", "https://"), true,
                QdrantSnapshotSink.PREFIX_PATTERN, "QDRANT_TARGET_PREFIX_REQUIRED", "{ \"operation\": \"collections\" }",
                Map.ofEntries(
                        entry("sourceRequirements", new LocalizedText(
                                "选择 Qdrant 1.16 单节点的稠密 Dot 集合。暂停集合写入后全量到 PostgreSQL，保留向量、ID 和载荷。",
                                "Select dense Dot collections on standalone Qdrant 1.16. Quiesce writes for the PostgreSQL full load, preserving vectors, IDs and payloads.")),
                        entry("sourceSelection", new LocalizedText(
                                "已选向量集合",
                                "Selected vector collections")),
                        entry("targetMapping", new LocalizedText(
                                "集合别名前缀",
                                "Collection alias prefix")),
                        entry("targetHelp", new LocalizedText(
                                "PostgreSQL 源表包含文本主键 point_id、非空 JSONB vector 和 payload。指定维度后全量写入 Dot 集合，通过前缀__表名查询。",
                                "Use PostgreSQL tables with a point_id text primary key and non-null vector and payload JSONB columns. Set dimensions, then query prefix__table after the Dot collection is published.")),
                        entry("sourceEndpoint", new LocalizedText(
                                "Qdrant REST 地址",
                                "Qdrant REST endpoint")),
                        entry("workspaceHelp", new LocalizedText(
                                "使用 collections 列出向量集合或别名，使用 {\"operation\":\"scroll\",\"collection\":\"名称\"} 预览向量和载荷，下一页可带上 next_offset。",
                                "Use collections to list collections and aliases. Preview vectors and payloads with {\"operation\":\"scroll\",\"collection\":\"name\"}, and use next_offset for the next page.")),
                        entry("connectionHelp", new LocalizedText(
                                "填写 Qdrant REST 地址。启用鉴权时在凭据字段填写 API Key，账号留空。",
                                "Use the Qdrant REST endpoint. If authentication is enabled, store the API key as the credential and leave the username empty."))),
                Map.ofEntries(
                        entry("QDRANT_TARGET_PREFIX_REQUIRED", new LocalizedText(
                                "请选择一个源 Schema，并使用小写字母开头、只含小写字母和数字的别名前缀。",
                                "Select one source schema and a lowercase alphanumeric alias prefix starting with a letter.")),
                        entry("QDRANT_TARGET_VECTOR_TABLE_REQUIRED", new LocalizedText(
                                "请选择具有 point_id 文本主键、vector 和 payload 非空 JSONB 列的表。",
                                "Use a point_id text primary key and non-null vector and payload JSONB columns.")),
                        entry("QDRANT_DENSE_DOT_COLLECTION_REQUIRED", new LocalizedText(
                                "请选择单一稠密 Float32 向量且距离度量为 Dot 的集合。",
                                "Choose one dense Float32 vector per point with the Dot distance metric.")),
                        entry("QDRANT_VECTOR_DIMENSION_MISMATCH", new LocalizedText(
                                "数据中的向量维度与目标设置不一致。",
                                "A vector does not match the configured destination dimensions.")),
                        entry("QDRANT_PERMISSION_DENIED", new LocalizedText(
                                "请核对连接用途保存的 Qdrant API Key 和操作权限。",
                                "Check the saved role’s Qdrant API key and permissions."))));
    }

    @Override public CatalogEvidence catalogEvidence(ConnectorCapability.Role role) {
        return switch (role) {
            case SOURCE -> new CatalogEvidence(ConnectorCapability.Status.VERIFIED,
                    "Qdrant 1.16.3 dense Dot collections to PostgreSQL 17.12. Native read-only key, paginated snapshots and restart after a durable capture were verified. Quiesce collection writes during full loads.",
                    "Qdrant 1.16.3 稠密 Dot 向量集合到 PostgreSQL 17.12 已验证只读 API Key、分页全量，以及原日志重启恢复。全量期间需暂停集合写入。",
                    List.of(new ConnectorCapability.Profile("1.16.3", "STANDALONE_QUIESCED_DOT_TO_POSTGRESQL",
                            List.of(ConnectorCapability.Mode.SNAPSHOT))));
            case SINK -> new CatalogEvidence(ConnectorCapability.Status.VERIFIED,
                    "PostgreSQL 17.12 keyed vector tables to Qdrant 1.16.3. Verified vector and payload readback, collection alias publication and journal recovery.",
                    "PostgreSQL 17.12 向量表到 Qdrant 1.16.3 已验证向量和载荷回读、发布集合别名及日志恢复。",
                    List.of(new ConnectorCapability.Profile("1.16.3", "POSTGRESQL_VECTOR_TABLE_TO_DOT_COLLECTION",
                            List.of(ConnectorCapability.Mode.SNAPSHOT))));
            case JOURNAL -> null;
        };
    }

    @Override public void validateEndpoint(String endpoint) { QdrantHttp.address(endpoint); }

    @Override public boolean validObject(String name) { return QdrantHttp.business(name); }

    @Override public void validateSource(SourceSettings settings) {
        if (settings.clusterId() == null || !settings.clusterId().matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}"))
            throw new IllegalArgumentException("QDRANT_SOURCE_CONFIGURATION_INVALID");
        validateEndpoint(settings.login().endpoint());
        var selected = settings.sourceTables().get(QdrantSnapshotSource.SCOPE);
        if (!List.of(QdrantSnapshotSource.SCOPE).equals(settings.namespaces()) || selected == null || selected.isEmpty()
                || selected.stream().anyMatch(name -> !validObject(name)))
            throw new IllegalArgumentException("QDRANT_SOURCE_SELECT_COLLECTION");
    }

    @Override public void validateSink(SinkSettings settings) {
        if (settings.mappings().size() != 1 || !"sync_meta".equals(settings.metadataNamespace())
                || !QdrantSnapshotSink.prefix(settings.mappings().values().iterator().next()))
            throw new IllegalArgumentException("QDRANT_TARGET_PREFIX_REQUIRED");
        dimensions(settings);
    }

    static int dimensions(SinkSettings settings) {
        String raw = settings.options().get("vectorDimensions");
        if (raw != null && raw.matches("[1-9][0-9]{0,3}")) {
            int dimensions = Integer.parseInt(raw);
            if (dimensions <= QdrantHttp.MAX_DIMENSIONS) return dimensions;
        }
        throw new IllegalArgumentException("QDRANT_VECTOR_DIMENSION_REQUIRED");
    }

    @Override public SourceAdapter openSource(SourceSettings settings) throws Exception {
        return new QdrantSnapshotSource(settings);
    }

    @Override public SinkAdapter openSink(SinkSettings settings, PublicationStore store) throws Exception {
        return new QdrantSnapshotSink(settings, store);
    }

    @Override public void validateTable(SinkSettings settings, TableSchema table) {
        QdrantSnapshotSink.validateTable(table);
    }

    @Override public String checkTarget(SinkSettings settings, List<TableSchema> tables) throws Exception {
        for (var table : tables)
            if (settings.mappings().containsKey(table.database)) validateTable(settings, table);
        return probe(settings.login());
    }

    @Override public String outputName(SinkSettings settings, TableSchema table) {
        return settings.mappings().get(table.database) + "__" + table.name;
    }

    @Override public String columnType(TableSchema.Column column) {
        return switch (column.name) {
            case "vector" -> "Float32[]";
            case "point_id" -> "Qdrant Point ID";
            default -> "JSON payload";
        };
    }

    @Override public String probe(Login login) throws Exception { return "Qdrant " + vector(login).version(); }

    @Override public List<CatalogItem> catalog(Login login, CatalogSelection selection) throws Exception {
        if (selection.schema() != null || selection.table() != null
                || selection.catalog() != null && !QdrantSnapshotSource.SCOPE.equals(selection.catalog()))
            throw new IllegalArgumentException("CONNECTION_EXPLORER_SELECTION_INVALID");
        var server = vector(login);
        server.version();
        var names = selection.catalog() == null ? List.of(QdrantSnapshotSource.SCOPE) : server.collections(false);
        return names.stream().filter(name -> selection.after() == null || name.compareTo(selection.after()) > 0)
                .limit(selection.limit() + 1L).map(name -> new CatalogItem(name,
                        selection.catalog() == null ? null : "TABLE", null)).toList();
    }

    @Override public Preview query(Login login, JsonNode request, int limit) throws Exception {
        var fields = new HashSet<String>();
        request.fieldNames().forEachRemaining(fields::add);
        if (!Set.of("operation", "collection", "offset").containsAll(fields)) throw invalid();
        String operation = arg(request, "operation");
        var server = vector(login);
        server.version();
        if ("collections".equals(operation) && request.size() == 1) {
            var rows = server.collections(true).stream().limit(limit + 1L).map(List::of).toList();
            return new Preview(List.of("collection"), List.copyOf(rows.subList(0, Math.min(rows.size(), limit))), rows.size() > limit);
        }
        String collection = arg(request, "collection");
        if (!"scroll".equals(operation) || !validObject(collection)) throw invalid();
        JsonNode offset = request.has("offset") ? QdrantHttp.pointId(arg(request, "offset")) : null;
        var results = server.scroll(collection, Math.min(20, limit), offset);
        var rows = new ArrayList<List<String>>();
        var next = results.path("next_page_offset");
        for (var point : results.path("points"))
            rows.add(List.of(point.path("id").asText(), bounded(point.path("vector").toString()),
                    bounded(point.path("payload").toString()), next.asText("")));
        return new Preview(List.of("point_id", "vector", "payload", "next_offset"), List.copyOf(rows),
                !next.isMissingNode() && !next.isNull());
    }

    private static QdrantHttp vector(Login login) { return new QdrantHttp(login.endpoint(), login.credential()); }

    private static String bounded(String text) { return text.length() <= CELL_LIMIT ? text : text.substring(0, CELL_LIMIT); }

    private static String arg(JsonNode request, String field) {
        String value = request.path(field).textValue();
        if (value == null || value.isEmpty() || value.length() > 512 || value.chars().anyMatch(Character::isISOControl))
            throw invalid();
        return value;
    }

    private static IllegalArgumentException invalid() { return new IllegalArgumentException("DATA_WORKSPACE_REQUEST_INVALID"); }
}
