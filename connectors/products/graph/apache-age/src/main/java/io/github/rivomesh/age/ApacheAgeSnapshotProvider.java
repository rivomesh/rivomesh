package io.github.rivomesh.age;

import io.github.rivomesh.api.ConnectorCapability;
import io.github.rivomesh.api.NativeSnapshotProvider;
import io.github.rivomesh.cdc.PublicationStore;
import io.github.rivomesh.cdc.SinkAdapter;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;

import static java.util.Map.entry;

/** Reads and publishes complete Apache AGE graphs with the original graph entity shape. */
public final class ApacheAgeSnapshotProvider implements NativeSnapshotProvider {
    private static final String PROFILE = "AGE_GRAPH_SNAPSHOT_V1";
    private static final String TABLE = ApacheAgeSnapshotSource.TABLE;

    @Override public String jdbcWorkspaceDriver() { return ApacheAgeJdbc.DRIVER; }

    @Override public Profile profile() {
        return new Profile(ApacheAgeSnapshotSource.TYPE, PROFILE, "AGE", "AGE GRAPH", Workspace.JDBC);
    }

    @Override public ConsoleBrand consoleBrand() {
        return new ConsoleBrand("Apache AGE", "GRAPH", "https://age.apache.org/", "META-INF/rivomesh/apache-age.png", false);
    }

    @Override public ConsoleHints consoleHints() {
        return new ConsoleHints("jdbc:postgresql://age.example:5432/graphs", List.of("jdbc:postgresql://"), false,
                ApacheAgeJdbc.GRAPH_NAME_PATTERN, "AGE_TARGET_GRAPH_NAME_REQUIRED", null,
                Map.ofEntries(
                        entry("sourceRequirements", new LocalizedText(
                                "选择 PostgreSQL 16 中已加载 Apache AGE 1.6.0 的连接。整图全量到 PostgreSQL，保留顶点、边、属性和原图实体 ID。",
                                "Select a PostgreSQL 16 connection with Apache AGE 1.6.0. Full graph exports preserve vertices, edges, properties and original graph entity IDs.")),
                        entry("sourceSelection", new LocalizedText(
                                "已选源图",
                                "Selected source graphs")),
                        entry("targetMapping", new LocalizedText(
                                "目标图名称",
                                "Destination graph name")),
                        entry("targetHelp", new LocalizedText(
                                "使用 PostgreSQL 的 graph_entities 表。全量完成后在一个目标事务内发布图，顶点和边的目标 ID 由 AGE 分配。",
                                "Use a PostgreSQL graph_entities table. After staging, the graph is published in one target transaction and AGE allocates destination IDs.")),
                        entry("wholeScope", new LocalizedText(
                                "已选源图",
                                "Selected source graphs"))),
                Map.ofEntries(
                        entry("AGE_TARGET_GRAPH_NAME_REQUIRED", new LocalizedText(
                                "选择一个源 Schema，并填写以小写字母开头的独立目标图名称。",
                                "Select one source schema and enter a dedicated graph name starting with a lowercase letter.")),
                        entry("AGE_TARGET_ENTITY_TABLE_REQUIRED", new LocalizedText(
                                "请选择 graph_entities 表。包含 entity_id 文本主键、kind、label、start_id、end_id 和 properties JSONB。",
                                "Select graph_entities with a text entity_id primary key, kind, label, start_id, end_id and JSONB properties.")),
                        entry("AGE_TARGET_ENTITY_LIMIT", new LocalizedText(
                                "单个图全量最多 5,000 个顶点和边。",
                                "A graph full load is limited to 5,000 vertices and edges combined.")),
                        entry("AGE_16_160_REQUIRED", new LocalizedText(
                                "请使用已安装 Apache AGE 1.6.0 的 PostgreSQL 16 数据库。",
                                "Choose PostgreSQL 16 with Apache AGE 1.6.0 installed."))));
    }

    @Override public String peerProduct(ConnectorCapability.Role role) { return "POSTGRESQL"; }

    @Override public CatalogEvidence catalogEvidence(ConnectorCapability.Role role) {
        return switch (role) {
            case SOURCE -> new CatalogEvidence(ConnectorCapability.Status.VERIFIED,
                    "Apache AGE 1.6.0 on PostgreSQL 16 to PostgreSQL 17.12. Verified vertex and edge export, original graph IDs and restart with local and PostgreSQL journals.",
                    "PostgreSQL 16 上的 Apache AGE 1.6.0 到 PostgreSQL 17.12 已验证顶点、边、原图 ID，以及本地或外部 PostgreSQL 日志重启。",
                    List.of(new ConnectorCapability.Profile("1.6.0", "POSTGRESQL16_GRAPH_TO_RELATIONAL_ENTITIES",
                            List.of(ConnectorCapability.Mode.SNAPSHOT))));
            case SINK -> new CatalogEvidence(ConnectorCapability.Status.VERIFIED,
                    "PostgreSQL graph entity tables to Apache AGE 1.6.0. Verified graph publication in one transaction, vertex properties, directed edges and restart.",
                    "PostgreSQL 图实体表到 Apache AGE 1.6.0 已验证单事务发布、顶点属性、有向边和重启检查。",
                    List.of(new ConnectorCapability.Profile("1.6.0", "RELATIONAL_ENTITIES_TO_POSTGRESQL16_GRAPH",
                            List.of(ConnectorCapability.Mode.SNAPSHOT))));
            case JOURNAL -> null;
        };
    }

    @Override public void validateEndpoint(String endpoint) {
        if (endpoint == null || !endpoint.startsWith("jdbc:postgresql://"))
            throw new IllegalArgumentException("TARGET_URL_INVALID");
    }

    @Override public void validateSource(SourceSettings settings) {
        if (settings.login().username() == null || settings.login().username().isBlank()
                || settings.clusterId() == null || !settings.clusterId().matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}"))
            throw new IllegalArgumentException("AGE_SOURCE_CONFIGURATION_INVALID");
        validateEndpoint(settings.login().endpoint());
        if (settings.namespaces().stream().anyMatch(name -> !ApacheAgeJdbc.graphName(name))
                || settings.sourceTables().values().stream().anyMatch(tables -> !List.of(TABLE).equals(tables)))
            throw new IllegalArgumentException("AGE_SOURCE_GRAPH_REQUIRED");
    }

    @Override public void validateSink(SinkSettings settings) {
        if (settings.mappings().size() != 1 || !"sync_meta".equals(settings.metadataNamespace())
                || !ApacheAgeJdbc.graphName(settings.mappings().values().iterator().next()))
            throw new IllegalArgumentException("AGE_TARGET_GRAPH_NAME_REQUIRED");
        validateEndpoint(settings.login().endpoint());
        if (settings.login().username() == null || settings.login().username().isEmpty())
            throw new IllegalArgumentException("TARGET_CONFIG_INVALID");
    }

    @Override public SourceAdapter openSource(SourceSettings settings) throws Exception {
        return new ApacheAgeSnapshotSource(settings);
    }

    @Override public SinkAdapter openSink(SinkSettings settings, PublicationStore store) throws Exception {
        return new ApacheAgeSnapshotSink(settings, store);
    }

    @Override public void validateTable(SinkSettings settings, TableSchema table) {
        ApacheAgeSnapshotSink.validateTable(table);
    }

    @Override public String checkTarget(SinkSettings settings, List<TableSchema> tables) throws Exception {
        for (var table : tables) {
            if (settings.mappings().containsKey(table.database)) validateTable(settings, table);
        }
        return "Apache AGE " + probe(settings.login());
    }

    @Override public String outputName(SinkSettings settings, TableSchema table) { return TABLE; }

    @Override public String columnType(TableSchema.Column column) {
        return "properties".equals(column.name) ? "agtype properties" : "AGE graph entity";
    }

    @Override public String probe(Login login) throws Exception {
        try (var connection = ApacheAgeJdbc.open(login)) {
            return "1.6.0";
        }
    }

    @Override public List<CatalogItem> catalog(Login login, CatalogSelection selection) throws Exception {
        String graph = selection.catalog();
        if (selection.schema() != null || selection.table() != null || graph != null && !validObject(graph))
            throw new IllegalArgumentException("CONNECTION_EXPLORER_SELECTION_INVALID");
        try (var connection = ApacheAgeJdbc.open(login)) {
            List<String> names = graph == null
                    ? ApacheAgeJdbc.graphs(connection).stream().map(ApacheAgeJdbc.Graph::name).toList()
                    : ApacheAgeJdbc.graphId(connection, graph) == null ? List.of() : List.of(TABLE);
            return names.stream()
                    .filter(name -> selection.after() == null || name.compareTo(selection.after()) > 0)
                    .limit(selection.limit() + 1L)
                    .map(name -> new CatalogItem(name, graph == null ? null : "TABLE", null))
                    .toList();
        }
    }

    @Override public boolean validObject(String name) { return ApacheAgeJdbc.graphName(name); }

    @Override public String prepareJdbc(Connection connection) throws SQLException {
        return ApacheAgeJdbc.prepare(connection);
    }
}
