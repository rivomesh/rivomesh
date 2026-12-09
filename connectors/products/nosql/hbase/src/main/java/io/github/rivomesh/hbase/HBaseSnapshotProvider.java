package io.github.rivomesh.hbase;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.ConnectorCapability;
import io.github.rivomesh.api.NativeSnapshotProvider;
import io.github.rivomesh.cdc.PublicationStore;
import io.github.rivomesh.cdc.SinkAdapter;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static java.util.Map.entry;

public final class HBaseSnapshotProvider implements NativeSnapshotProvider {
    private static final int CELL_LIMIT = 8_192;
    private static final int RESPONSE_LIMIT = 262_144;
    private static final String SOURCE_ONLY = "HBASE_SOURCE_POSTGRESQL_SNAPSHOT_REQUIRED";

    @Override public Profile profile() {
        return new Profile(HBaseSnapshotSource.TYPE, "hbase-stargate-snapshot", "HBASE",
                "HBASE CELL SNAPSHOT", Workspace.QUERY);
    }

    @Override public boolean supportsSink() { return false; }
    @Override public boolean catalogColumns() { return true; }
    @Override public String sourceAdmissionError() { return SOURCE_ONLY; }

    @Override public ConsoleBrand consoleBrand() {
        return new ConsoleBrand("Apache HBase", "NOSQL", "https://hbase.apache.org/",
                "META-INF/rivomesh/hbase.png", true);
    }

    @Override public CatalogEvidence catalogEvidence(ConnectorCapability.Role role) {
        if (role != ConnectorCapability.Role.SOURCE) return null;
        return new CatalogEvidence(ConnectorCapability.Status.VERIFIED,
                "Verified HBase 2.6.7 REST catalog and row queries, quiesced full loads to PostgreSQL 17, binary cell values, and restart with local or PostgreSQL journals.",
                "HBase 2.6.7 已验证 REST 目录及行查询、暂停源表写入后的全量到 PostgreSQL 17、二进制单元格，以及本地和 PostgreSQL 日志恢复。",
                List.of(new ConnectorCapability.Profile("2.6.7", "STARGATE_QUIESCED_LATEST_CELLS_POSTGRESQL",
                        List.of(ConnectorCapability.Mode.SNAPSHOT))));
    }

    @Override public ConsoleHints consoleHints() {
        return new ConsoleHints("https://hbase-rest.example:8080", List.of("http://", "https://"), true,
                null, null, "{ \"operation\": \"tables\" }",
                Map.of(
                        "sourceRequirements", new LocalizedText(
                                "选择 HBase 2.6 REST 连接和源表，暂停源表写入后执行全量。同步最新可见单元格到 PostgreSQL，保留二进制行键、列名、值和单元格时间戳。",
                                "Select an HBase 2.6 REST connection and source tables. Quiesce source writes for the full load. PostgreSQL receives the latest visible cells with binary row keys, columns, values, and cell timestamps."),
                        "sourceSelection", new LocalizedText("已选 HBase 命名空间", "Selected HBase namespaces"),
                        "sourceEndpoint", new LocalizedText("HBase REST 地址", "HBase REST endpoint"),
                        "connectionHelp", new LocalizedText("填写 HBase REST 网关的 HTTP(S) 地址。HTTPS 支持网关的 Basic 认证。",
                                "Use the HBase REST gateway over HTTP(S). HTTPS supports gateway Basic authentication."),
                        "workspaceHelp", new LocalizedText(
                                "只读 HBase REST。使用 tables 列出表，或提交 {\"operation\":\"get\",\"table\":\"名称\",\"row\":\"键\"} 查询行。列和值以 Base64 显示。",
                                "Read-only HBase REST. Use tables to list tables, or submit {\"operation\":\"get\",\"table\":\"name\",\"row\":\"key\"} to query a row. Columns and values use Base64.")),
                Map.ofEntries(
                        entry("HBASE_SOURCE_SELECTION_REQUIRED", new LocalizedText("请从目录勾选要同步的 HBase 表。", "Select HBase tables in the source catalog.")),
                        entry(SOURCE_ONLY, new LocalizedText("HBase 源端仅支持全量写入 PostgreSQL 的新业务表。", "HBase source requires a PostgreSQL full snapshot with newly created tables.")),
                        entry("HBASE_SOURCE_26_REQUIRED", new LocalizedText("请选择 HBase 2.6 REST 服务，并核对预期版本。", "Use HBase 2.6 REST and check the expected version.")),
                        entry("HBASE_SOURCE_PERMISSION_DENIED", new LocalizedText("核对 HBase REST 账号及目录、读取和扫描权限。", "Check the HBase REST account and its catalog, read and scan privileges.")),
                        entry("HBASE_SOURCE_OBJECT_OR_CURSOR_UNAVAILABLE", new LocalizedText("源表或扫描游标已不可用，请核对 HBase REST 对象。", "The source table or scanner is unavailable. Check the HBase REST object.")),
                        entry("HBASE_SOURCE_ROW_LIMIT", new LocalizedText("行键超过 2 KiB 或编码后单行超过 512 KiB。", "A row key exceeds 2 KiB or an encoded row exceeds 512 KiB.")),
                        entry("HBASE_SOURCE_RESPONSE_LIMIT", new LocalizedText("HBase REST 扫描批次超过 4 MiB。", "An HBase REST scanner batch exceeded 4 MiB.")),
                        entry("HBASE_SOURCE_CONNECTION_RETRY", new LocalizedText("核对执行节点到 HBase REST 的连通性及响应时间。", "Check the executor's access to HBase REST and its response time."))));
    }

    @Override public void validateEndpoint(String endpoint) {
        if (endpoint == null) throw new IllegalArgumentException("HBASE_SOURCE_CONFIGURATION_INVALID");
        HBaseRest.endpoint(endpoint);
    }

    @Override public void validateSource(SourceSettings settings) {
        validateEndpoint(settings.login().endpoint());
        if (settings.sourceTables().isEmpty()
                || settings.namespaces().stream().anyMatch(name -> !HBaseRest.namespace(name) || name.equals("hbase"))
                || settings.sourceTables().values().stream().flatMap(List::stream).anyMatch(name -> !HBaseRest.table(name)))
            throw new IllegalArgumentException("HBASE_SOURCE_SELECTION_REQUIRED");
    }

    @Override public SourceAdapter openSource(SourceSettings settings) throws Exception {
        return new HBaseSnapshotSource(settings);
    }

    @Override public String probe(Login login) throws Exception {
        String version = hbase(login, "/version/cluster").path("Version").asText();
        if (!version.matches("[0-9]+[.][0-9]+[.][0-9]+.*")) throw new IllegalStateException("CONNECTION_PROFILE_MISMATCH");
        return version;
    }

    @Override public void validateSink(SinkSettings settings) { throw unsupportedSink(); }
    @Override public SinkAdapter openSink(SinkSettings settings, PublicationStore store) { throw unsupportedSink(); }
    @Override public void validateTable(SinkSettings settings, TableSchema table) { throw unsupportedSink(); }
    @Override public String checkTarget(SinkSettings settings, List<TableSchema> tables) { throw unsupportedSink(); }
    @Override public String outputName(SinkSettings settings, TableSchema table) { throw unsupportedSink(); }
    @Override public String columnType(TableSchema.Column column) { throw unsupportedSink(); }

    private static UnsupportedOperationException unsupportedSink() {
        return new UnsupportedOperationException("NATIVE_SNAPSHOT_TARGET_UNSUPPORTED");
    }

    @Override public Preview query(Login login, JsonNode request, int limit)
            throws Exception {
        fields(request, "operation", "table", "row");
        String operation = arg(request, "operation");
        var rows = new ArrayList<List<String>>();
        if ("tables".equals(operation)) {
            if (request.size() != 1) throw invalid();
            for (var table : hbase(login, "/").path("table")) {
                rows.add(List.of(bounded(table.path("name").asText())));
                if (rows.size() > limit) break;
            }
            return table(List.of("table"), rows, limit);
        }
        if (!"get".equals(operation)) throw invalid();
        String table = arg(request, "table");
        if (!table.matches("(?:[A-Za-z0-9_]+:)?[A-Za-z0-9_][A-Za-z0-9_.-]*")) throw invalid();
        String row = arg(request, "row");
        // Asterisk has range semantics in the HBase REST row API. Slashes separate row/column/version.
        if (row.equals(".") || row.equals("..") || row.contains("*") || row.contains("/") || row.contains("%")) throw invalid();
        JsonNode response = hbase(login, "/" + segment(table) + "/" + segment(row));
        for (var record : response.path("Row")) {
            for (var cell : record.path("Cell")) {
                rows.add(List.of(bounded(record.path("key").asText()), bounded(cell.path("column").asText()),
                        cell.path("timestamp").asText(), bounded(cell.path("$").asText())));
                if (rows.size() > limit) return table(List.of("row_base64", "column_base64", "timestamp", "value_base64"), rows, limit);
            }
        }
        return table(List.of("row_base64", "column_base64", "timestamp", "value_base64"), rows, limit);
    }

    private static JsonNode hbase(Login login, String path) throws Exception {
        var rest = new HBaseRest(login.endpoint(), login.username(), login.credential());
        try { return rest.get(path, RESPONSE_LIMIT); }
        catch (HBaseRest.ResponseError failure) {
            if (failure.status == 401 || failure.status == 403)
                throw new SQLException("CONNECTION_AUTHENTICATION_REJECTED", "28000", failure);
            if (failure.status == 404 && !path.startsWith("/version"))
                throw new IllegalStateException("DATA_WORKSPACE_OBJECT_NOT_FOUND");
            if (failure.status == 413) throw new IllegalStateException("SQL_WORKSPACE_RESPONSE_LIMIT");
            throw new IllegalStateException("CONNECTION_PROFILE_MISMATCH");
        }
    }

    @Override public List<CatalogItem> catalog(Login login, CatalogSelection selection) throws Exception {
        String catalog = selection.catalog();
        if (selection.schema() != null || selection.table() != null
                && (selection.after() != null && !selection.after().matches("[1-9][0-9]{0,8}")))
            throw invalid();
        if (selection.table() != null) {
            String path = HBaseRest.tablePath(catalog, selection.table());
            JsonNode families = hbase(login, "/" + path + "/schema").path("ColumnSchema");
            int first = selection.after() == null ? 0 : Integer.parseInt(selection.after());
            var result = new ArrayList<CatalogItem>();
            for (int index = first; index < families.size() && result.size() <= selection.limit(); index++)
                result.add(new CatalogItem(families.get(index).path("name").asText(), "COLUMN FAMILY", index + 1));
            return List.copyOf(result);
        }
        var names = new java.util.TreeSet<String>();
        for (var table : hbase(login, "/").path("table")) {
            var parts = table.path("name").asText().split(":", 2);
            String namespace = parts.length == 1 ? "default" : parts[0];
            String name = parts[parts.length - 1];
            if (!HBaseRest.namespace(namespace) || "hbase".equals(namespace) || !HBaseRest.table(name)) continue;
            if (catalog == null) names.add(namespace);
            else if (catalog.equals(namespace)) names.add(name);
        }
        return names.stream().filter(name -> selection.after() == null || name.compareTo(selection.after()) > 0)
                .limit(selection.limit() + 1L)
                .map(name -> new CatalogItem(name, catalog == null ? null : "TABLE", null)).toList();
    }

    private static Preview table(List<String> columns, List<List<String>> rows, int limit) {
        return new Preview(columns, List.copyOf(rows.subList(0, Math.min(rows.size(), limit))), rows.size() > limit);
    }

    private static String segment(String text) {
        return URLEncoder.encode(text, StandardCharsets.UTF_8).replace("+", "%20");
    }

    private static String bounded(String text) {
        return text == null || text.length() <= CELL_LIMIT ? text : text.substring(0, CELL_LIMIT);
    }

    private static String arg(JsonNode request, String field) {
        String value = request.path(field).textValue();
        if (value == null || value.isEmpty() || value.length() > 512 || value.chars().anyMatch(Character::isISOControl))
            throw invalid();
        return value;
    }

    private static void fields(JsonNode request, String... allowed) {
        var names = new HashSet<String>();
        request.fieldNames().forEachRemaining(names::add);
        if (!Set.of(allowed).containsAll(names)) throw invalid();
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("DATA_WORKSPACE_REQUEST_INVALID");
    }
}
