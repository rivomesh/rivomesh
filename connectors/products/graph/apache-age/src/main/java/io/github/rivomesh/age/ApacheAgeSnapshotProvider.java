package io.github.rivomesh.age;

import io.github.rivomesh.api.ConnectorCapability;
import io.github.rivomesh.api.JdbcWorkspaceProvider;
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
public final class ApacheAgeSnapshotProvider implements NativeSnapshotProvider, io.github.rivomesh.api.ReplicationProfile.KeyedTarget, io.github.rivomesh.api.FidelityProvider {
    @Override public java.util.Optional<Description> describe(Scope scope) {
        var profile=profile();
        if (!scope.product().equals(profile.product()) || !scope.version().equals(profile.id())
                || !scope.stableResourceId().equals(profile.id()) || !"PAIR".equals(scope.dialect())
                || !"SINGLE".equals(scope.topology()) || !"1".equals(scope.revision())) return java.util.Optional.empty();
        return java.util.Optional.of(new Description(1,scope,new Descriptor("PAIR",profile.product(),
                profile.id(),"graph",Map.of("peer",profile.product()),List.of(),"JSON")));
    }
    private static final String PROFILE = "AGE_GRAPH_SNAPSHOT_V1";
    private static final String TABLE = ApacheAgeSnapshotSource.TABLE;

    @Override public String jdbcWorkspaceDriver() { return ApacheAgeJdbc.DRIVER; }

    @Override public JdbcWorkspaceProvider.EditorDialect workspaceEditorDialect() {
        return JdbcWorkspaceProvider.EditorDialect.POSTGRESQL;
    }

    @Override public JdbcWorkspaceProvider.CompletionProfile workspaceCompletionProfile() {
        return new JdbcWorkspaceProvider.CompletionProfile(1, "\"",
                List.of("WITH", "RECURSIVE", "RETURNING", "ILIKE", "LATERAL", "DISTINCT"),
                List.of("coalesce", "date_trunc", "jsonb_build_object", "pg_total_relation_size"));
    }

    @Override public Profile profile() {
        return new Profile(ApacheAgeSnapshotSource.TYPE, PROFILE, "AGE", "AGE GRAPH", Workspace.JDBC);
    }

    @Override public ConsoleBrand consoleBrand() {
        return new ConsoleBrand("Apache AGE", "GRAPH", "https://age.apache.org/", "META-INF/rivomesh/apache-age.png", false);
    }

    private static final String RELATIONS = """
            WITH visible AS (
              SELECT n.nspname, c.* FROM pg_catalog.pg_class c
              JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
              WHERE c.relkind IN ('r','p','v','m') AND left(n.nspname,3)<>'pg_'
                AND n.nspname NOT IN ('information_schema','ag_catalog')
                AND NOT EXISTS (SELECT FROM ag_catalog.ag_graph g WHERE g.namespace=n.oid)
                AND pg_catalog.has_schema_privilege(n.oid,'USAGE')
                AND pg_catalog.has_table_privilege(c.oid,'SELECT')
            )
            """;

    @Override public List<WorkspaceExample> workspaceExamples() {
        return List.of(
                new WorkspaceExample(new LocalizedText("图与标签","Graphs and labels"), """
                        SELECT g.name AS graph_name, g.graphid::text AS graph_id,
                               l.name AS label_name, CASE l.kind WHEN 'v' THEN 'vertex' ELSE 'edge' END AS label_kind
                        FROM ag_catalog.ag_graph g JOIN ag_catalog.ag_label l ON g.graphid = l.graph
                        WHERE g.name::text ~ '^[a-z][a-z0-9_]{0,30}$'
                          AND left(g.name::text,9) <> 'rivo_age_'
                          AND l.name NOT IN ('_ag_label_vertex','_ag_label_edge')
                          AND pg_catalog.has_schema_privilege(g.namespace,'USAGE')
                          AND pg_catalog.has_table_privilege(l.relation,'SELECT')
                        ORDER BY g.name,l.name LIMIT 100"""),
                new WorkspaceExample(new LocalizedText("顶点预览（替换 example）","Vertices (replace example)"), """
                        SELECT pg_catalog.format('%s', vertex) AS vertex FROM ag_catalog.cypher('example',
                          $$ MATCH (v) RETURN v LIMIT 25 $$) AS (vertex ag_catalog.agtype)"""),
                new WorkspaceExample(new LocalizedText("单跳关系（替换 example）","One hop (replace example)"), """
                        SELECT src::text, edge::text AS edge, dst::text FROM ag_catalog.cypher('example',
                          $$ MATCH (a)-[r]->(b) RETURN id(a), type(r), id(b) LIMIT 25 $$)
                          AS (src ag_catalog.agtype, edge ag_catalog.agtype, dst ag_catalog.agtype)"""),
                new WorkspaceExample(new LocalizedText("图标签统计", "Graph label statistics"), """
                        SELECT g.name AS graph_name, l.name AS label_name,
                               CASE WHEN c.reltuples >= 0 THEN c.reltuples::bigint END AS estimated_rows,
                               pg_catalog.pg_total_relation_size(c.oid) AS total_bytes,
                               s.seq_scan, s.idx_scan, s.last_analyze, s.last_autoanalyze
                        FROM ag_catalog.ag_graph g JOIN ag_catalog.ag_label l ON g.graphid = l.graph
                        JOIN pg_catalog.pg_class c ON c.oid = l.relation
                        LEFT JOIN pg_catalog.pg_stat_all_tables s ON s.relid = c.oid
                        WHERE g.name::text ~ '^[a-z][a-z0-9_]{0,30}$'
                          AND left(g.name::text,9) <> 'rivo_age_'
                          AND l.name NOT IN ('_ag_label_vertex','_ag_label_edge')
                          AND pg_catalog.has_schema_privilege(g.namespace,'USAGE')
                          AND pg_catalog.has_table_privilege(l.relation,'SELECT')
                        ORDER BY g.name,l.name LIMIT 100"""),
                new WorkspaceExample(new LocalizedText("关系字段与注释","Columns and comments"), RELATIONS + """
                        SELECT c.nspname,c.relname,a.attname,pg_catalog.format_type(a.atttypid,a.atttypmod),
                               a.attnotnull,pg_catalog.pg_get_expr(d.adbin,d.adrelid) AS default_expr,
                               pg_catalog.col_description(c.oid,a.attnum) AS description,
                               pg_catalog.format('SELECT * FROM %I.%I LIMIT 100',c.nspname,c.relname) AS preview_sql
                        FROM visible c JOIN pg_catalog.pg_attribute a ON a.attrelid=c.oid
                        LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid=c.oid AND d.adnum=a.attnum
                        WHERE a.attnum>0 AND NOT a.attisdropped ORDER BY 1,2,a.attnum LIMIT 100"""),
                new WorkspaceExample(new LocalizedText("约束与索引定义","Constraints and indexes"), RELATIONS + """
                        SELECT c.nspname,c.relname,k.conname,pg_catalog.pg_get_constraintdef(k.oid) AS definition
                        FROM visible c JOIN pg_catalog.pg_constraint k ON k.conrelid=c.oid
                        UNION ALL
                        SELECT c.nspname,c.relname,i.relname,pg_catalog.pg_get_indexdef(i.oid)
                        FROM visible c JOIN pg_catalog.pg_index x ON x.indrelid=c.oid
                        JOIN pg_catalog.pg_class i ON i.oid=x.indexrelid ORDER BY 1,2,3 LIMIT 100"""),
                new WorkspaceExample(new LocalizedText("关系统计与分区","Relation statistics and partitions"), RELATIONS + """
                        SELECT c.nspname,c.relname,c.relkind,
                               CASE WHEN c.reltuples>=0 THEN c.reltuples::bigint END AS estimated_rows,
                               pg_catalog.pg_total_relation_size(c.oid) AS total_bytes,s.seq_scan,s.idx_scan,
                               pg_catalog.pg_get_expr(c.relpartbound,c.oid) AS partition_bound,
                               CASE WHEN c.relkind IN ('v','m') THEN pg_catalog.pg_get_viewdef(c.oid) END AS view_sql
                        FROM visible c LEFT JOIN pg_catalog.pg_stat_all_tables s ON s.relid=c.oid
                        ORDER BY 1,2 LIMIT 100"""),
                new WorkspaceExample(new LocalizedText("当前库等待与慢会话","Database waits and long-running sessions"), """
                        SELECT pid,state,wait_event_type,wait_event,now()-query_start AS duration,
                               pg_catalog.pg_is_in_recovery() AS is_replica
                        FROM pg_catalog.pg_stat_activity WHERE datname=current_database() AND state='active'
                        ORDER BY query_start LIMIT 100"""));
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
                    "Apache AGE 1.6.0 on PostgreSQL 16 to PostgreSQL 17.12. Verified vertex and edge export, original graph IDs and restart with local and PostgreSQL journals. Legacy I/U/D uses a frozen baseline and public.rm_graph_feed. Explicit pgoutput requires a dedicated slot and an unfiltered publication of all fixed labels with full replica identity.",
                    "PostgreSQL 16 上的 Apache AGE 1.6.0 到 PostgreSQL 17.12 已验证顶点、边、原图 ID，以及本地或外部 PostgreSQL 日志重启。兼容路径需冻结基线并由上游发布到 public.rm_graph_feed。可选 pgoutput 需专用复制槽、固定标签、所有标签表完整发布及完整行标识。",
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

    @Override public String sinkChangeProtocol() { return "KEYED_PUBLICATION_V1"; }

    @Override public void validateSink(SinkSettings settings) {
        if (settings.mappings().size() != 1 || !"sync_meta".equals(settings.metadataNamespace())
                || !ApacheAgeJdbc.graphName(settings.mappings().values().iterator().next()))
            throw new IllegalArgumentException("AGE_TARGET_GRAPH_NAME_REQUIRED");
        validateEndpoint(settings.login().endpoint());
        if (settings.login().username() == null || settings.login().username().isEmpty())
            throw new IllegalArgumentException("TARGET_CONFIG_INVALID");
    }

    @Override public String changeProtocol(){return io.github.rivomesh.cdc.PublishedBatchFeed.PROTOCOL;}

    @Override public void validateChanges(SourceSettings settings){
        validateSource(settings);
        if(settings.namespaces().size()!=1 || settings.sourceTables().values().stream().mapToInt(List::size).sum()>1)
            throw new IllegalArgumentException("CATALOG_CHANGE_TABLE_REQUIRED");
    }

    @Override public Map<String, Factory> captureFactories() {
        return Map.of("APPEND_FEED", context -> openChanges(context.settings()),
                AgeLogicalSource.ROUTE, context -> {
                    validateChanges(context.settings());
                    return new AgeLogicalSource(context.settings(), context.maxRows());
                });
    }

    @Override public SourceAdapter openChanges(SourceSettings settings)throws Exception{
        validateChanges(settings);
        return new io.github.rivomesh.cdc.PublishedAppendSource(openSource(settings),settings.clusterId(),1000,
                new io.github.rivomesh.cdc.PublishedBatchFeed(){
            @Override protected com.fasterxml.jackson.databind.JsonNode fetch(
                    io.github.rivomesh.cdc.TableSchema table,String record)throws Exception{
                try(var db=ApacheAgeJdbc.open(settings.login());
                    var query=db.prepareStatement("SELECT body::text FROM public.rm_graph_feed WHERE graph_name=? AND record_id=? LIMIT 2")){
                    query.setString(1,table.database);
                    query.setString(2,record);
                    query.setQueryTimeout(10);
                    try(var result=query.executeQuery()){
                        if(!result.next())throw new IllegalStateException("SOURCE_LOG_GAP");
                        var body=io.github.rivomesh.cdc.Codec.JSON.readTree(result.getString(1));
                        if(result.next())throw new IllegalStateException("SOURCE_LOG_GAP");
                        return body;
                    }
                }
            }
        });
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
        return ApacheAgeJdbc.prepare(connection, true);
    }
}
