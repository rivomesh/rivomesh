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
import java.util.Base64;
import java.util.List;
import java.util.Map;

import static java.util.Map.entry;
import static io.github.rivomesh.api.DataWorkspaceProvider.allowFields;
import static io.github.rivomesh.api.DataWorkspaceProvider.invalidRequest;
import static io.github.rivomesh.api.DataWorkspaceProvider.requiredText;

public final class HBaseSnapshotProvider implements NativeSnapshotProvider, io.github.rivomesh.api.ReplicationProfile.KeyedTarget, io.github.rivomesh.api.FidelityProvider {
    @Override public java.util.Optional<Description> describe(Scope scope) {
        var profile=profile();
        if (!scope.product().equals(profile.product()) || !scope.version().equals(profile.id())
                || !scope.stableResourceId().equals(profile.id()) || !"PAIR".equals(scope.dialect())
                || !"SINGLE".equals(scope.topology()) || !"1".equals(scope.revision())) return java.util.Optional.empty();
        return java.util.Optional.of(new Description(1,scope,new Descriptor("PAIR",profile.product(),
                profile.id(),"cells",Map.of("peer",profile.product()),List.of(),"JSON")));
    }

    private static final int RESPONSE_LIMIT = 262_144;
    private static final String SOURCE_ONLY = "HBASE_SOURCE_POSTGRESQL_SNAPSHOT_REQUIRED";

    @Override public Profile profile() {
        return new Profile(HBaseSnapshotSource.TYPE, "hbase-stargate-snapshot", "HBASE",
                "HBASE CELL SNAPSHOT", Workspace.QUERY);
    }

    @Override public boolean catalogColumns() { return true; }
    @Override public String sinkChangeProtocol(){return "HBASE_VERSIONED_ROWS_V1";}
    @Override public String changeProtocol(){return "HBASE_ORDERED_FEED_V1";}
    @Override public void validateChanges(SourceSettings settings){
        validateSource(settings);
        if(settings.namespaces().size()!=1 || settings.sourceTables().size()!=1
                || settings.sourceTables().getOrDefault(settings.namespaces().getFirst(),List.of()).size()!=1
                || settings.sourceTables().get(settings.namespaces().getFirst()).getFirst().length()>56)
            throw new IllegalArgumentException("HBASE_CHANGE_TABLE_REQUIRED");
    }
    @Override public java.util.Map<String,Factory> captureFactories() {
        Factory open = context -> openChanges(context.settings());
        return java.util.Map.of("WAL_REPLICATION",open,"APPEND_FEED",open);
    }

    @Override public SourceAdapter openChanges(SourceSettings settings)throws Exception{
        validateChanges(settings);
        return new HBaseChangeSource(settings,new HBaseSnapshotSource(settings));
    }
    @Override public String sourceAdmissionError() { return SOURCE_ONLY; }

    @Override public ConsoleBrand consoleBrand() {
        return new ConsoleBrand("Apache HBase", "NOSQL", "https://hbase.apache.org/",
                "META-INF/rivomesh/hbase.png", true);
    }

    @Override public CatalogEvidence catalogEvidence(ConnectorCapability.Role role) {
        if (role == ConnectorCapability.Role.SINK) return new CatalogEvidence(ConnectorCapability.Status.AVAILABLE,
                "PostgreSQL snapshots and incremental row versions over Stargate. Incremental delivery requires primary keys. Consume sealed batches only. Live rows use Put and Delete. History retains tombstones. Native HBase pairs require the operator-bound SDK writer and distinct namespaces on one cluster.",
                "通过 Stargate 接收 PostgreSQL 全量和增量。增量表须有主键，按版本写入专用 rm_ 表。当前行执行 Put 和 Delete，历史保留删除标记。按完成标记读取整批。同构任务限同集群独立命名空间，需部署绑定表及 Region 的 SDK 写入器。",
                List.of(new ConnectorCapability.Profile("2.1.3","STARGATE_MANIFEST",List.of(ConnectorCapability.Mode.SNAPSHOT)),
                        new ConnectorCapability.Profile("2.1.3","STARGATE_VERSIONED_ROWS",List.of(ConnectorCapability.Mode.SNAPSHOT,ConnectorCapability.Mode.INCREMENTAL))));
        if (role != ConnectorCapability.Role.SOURCE) return null;
        return new CatalogEvidence(ConnectorCapability.Status.VERIFIED,
                "Verified HBase 2.6.7 REST catalog and row queries, quiesced full loads to PostgreSQL 17, binary cell values, and restart. 2.1.3 supports a single-region WAL replication plugin or an application-published ordered feed. Pause writes during initialization. Native pairs use versioned cell batches and explicit delete scopes.",
                "HBase 2.6.7 已验证 REST 目录及行查询、暂停源表写入后的全量到 PostgreSQL 17、二进制单元格，以及本地和 PostgreSQL 日志恢复。2.1.3 支持单 Region 表 WAL 复制插件或应用有序变更表，初始化及全量期间需停写。同构任务传递多版本单元格及原生删除范围。",
                List.of(new ConnectorCapability.Profile("2.6.7", "STARGATE_QUIESCED_LATEST_CELLS_POSTGRESQL",
                        List.of(ConnectorCapability.Mode.SNAPSHOT)),
                        new ConnectorCapability.Profile("2.1.3","SINGLE_REGION_WAL",List.of(ConnectorCapability.Mode.SNAPSHOT,ConnectorCapability.Mode.INCREMENTAL)),
                        new ConnectorCapability.Profile("2.1.3","STARGATE_ORDERED_FEED",
                                List.of(ConnectorCapability.Mode.SNAPSHOT,ConnectorCapability.Mode.INCREMENTAL))));
    }

    @Override public List<WorkspaceExample> workspaceExamples() {
        return List.of(
                new WorkspaceExample(new LocalizedText("表目录","Tables"), "{\"operation\":\"tables\"}"),
                new WorkspaceExample(new LocalizedText("列族","Families"), "{\"operation\":\"families\",\"table\":\"events\"}"),
                new WorkspaceExample(new LocalizedText("行详情","Row"), "{\"operation\":\"get\",\"table\":\"events\",\"row\":\"k\"}"),
                new WorkspaceExample(new LocalizedText("指定版本（毫秒）","Cell version (ms)"),
                        "{\"operation\":\"get\",\"table\":\"events\",\"row\":\"k\",\"family\":\"f\",\"timestamp\":1714000000000}"));
    }

    @Override public ConsoleHints consoleHints() {
        return new ConsoleHints("https://hbase-rest.example:8080", List.of("http://", "https://"), true,
                "[a-z][a-z0-9_]{0,30}", "HBASE_TARGET_NAMESPACE_REQUIRED", "{ \"operation\": \"tables\" }",
                Map.of(
                        "sourceRequirements", new LocalizedText(
                                "选择 HBase 2.1 或 2.6 REST 连接和源表，暂停源表写入后执行全量。同步最新可见单元格到 PostgreSQL，保留二进制行键、列名、值和单元格时间戳。增量需使用单 Region WAL 复制插件，或由应用在 rm_cdc_源表名 中按顺序发布完整行变更。",
                                "Select an HBase 2.1 or 2.6 REST connection and source tables. Quiesce source writes for the full load. PostgreSQL receives the latest visible cells with binary row keys, columns, values, and cell timestamps. Use the single-region WAL plugin or an application feed in rm_cdc_<table> for incremental mode."),
                        "targetMapping", new LocalizedText("目标命名空间","Destination namespace"),
                        "targetHelp", new LocalizedText("预建专用 rm_源表名 表，仅含 rm 列族且不设 TTL。增量需主键和完整行镜像，按 seal 标记读取已提交版本。",
                                "Precreate dedicated rm_<source table> tables with only the rm family and no TTL. Incremental writes require primary keys and full images. Read only sealed batches."),
                        "sourceSelection", new LocalizedText("已选 HBase 命名空间", "Selected HBase namespaces"),
                        "sourceEndpoint", new LocalizedText("HBase REST 地址", "HBase REST endpoint"),
                        "connectionHelp", new LocalizedText("填写 HBase REST 网关的 HTTP(S) 地址。HTTPS 支持网关的 Basic 认证。",
                                "Use the HBase REST gateway over HTTP(S). HTTPS supports gateway Basic authentication."),
                        "workspaceHelp", new LocalizedText(
                                "只读 HBase REST。使用 tables 列出表，families 加 table 查看列族，或提交 {\"operation\":\"get\",\"table\":\"名称\",\"row\":\"键\"} 查询行。列和值以 Base64 显示。",
                                "Read-only HBase REST. Use tables to list tables, families with table to inspect column families, or submit {\"operation\":\"get\",\"table\":\"name\",\"row\":\"key\"} to query a row. Columns and values use Base64.")),
                Map.ofEntries(
                        entry("HBASE_SOURCE_SELECTION_REQUIRED", new LocalizedText("请从目录勾选要同步的 HBase 表。", "Select HBase tables in the source catalog.")),
                        entry(SOURCE_ONLY, new LocalizedText("HBase 源端需先全量写入 PostgreSQL 新表，继续增量需配置有序变更表。", "Start with a snapshot into new PostgreSQL tables. Incremental capture requires an ordered feed.")),
                        entry("HBASE_SOURCE_26_REQUIRED", new LocalizedText("请选择 HBase 2.1 或 2.6 REST 服务，并核对预期版本。", "Use HBase 2.1 or 2.6 REST and check the expected version.")),
                        entry("HBASE_CHANGE_TABLE_REQUIRED",new LocalizedText("有序变更需选择一个命名空间中的一张表，表名最多 56 个字符。","Choose one namespace and one table with up to 56 characters.")),
                        entry("HBASE_TARGET_SNAPSHOT_ONLY", new LocalizedText("HBase 目标需要 PostgreSQL 源，支持仅全量或全量加增量。","Choose PostgreSQL with snapshot or snapshot plus incremental delivery.")),
                        entry("HBASE_TARGET_PRIMARY_KEY_REQUIRED",new LocalizedText("增量投递需要源表主键。","Incremental delivery requires a source primary key.")),
                        entry("HBASE_TARGET_NAMESPACE_REQUIRED", new LocalizedText("指定一个目标命名空间，使用默认元数据名称。","Select one target namespace with the default metadata name.")),
                        entry("HBASE_TARGET_FAMILY_REQUIRED", new LocalizedText("请预建仅含 rm 列族且无 TTL 的目标表。","Precreate a target table with only the rm family and no TTL.")),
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
        if(settings.sameProduct() && (settings.namespaces().size()!=1 || settings.sourceTables().size()!=1
                || settings.sourceTables().getOrDefault(settings.namespaces().getFirst(),List.of()).size()!=1))
            throw new IllegalArgumentException("HBASE_SOURCE_SELECTION_REQUIRED");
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

    @Override public void validateSink(SinkSettings settings) {
        validateEndpoint(settings.login().endpoint());
        if(settings.mappings().size()!=1 || !"sync_meta".equals(settings.metadataNamespace())
                || settings.mappings().values().stream().anyMatch(n->!n.matches("[a-z][a-z0-9_]{0,30}") || n.equals("hbase")))
            throw new IllegalArgumentException("HBASE_TARGET_NAMESPACE_REQUIRED");
    }
    @Override public SinkAdapter openSink(SinkSettings settings,PublicationStore store)throws Exception {
        validateSink(settings);
        return new HBaseSnapshotSink(this,settings,store);
    }
    @Override public void validateTable(SinkSettings settings,TableSchema table) {
        if(settings.incremental() && table.primaryKey.isEmpty())throw new IllegalArgumentException("HBASE_TARGET_PRIMARY_KEY_REQUIRED");
        if(!table.name.matches("[a-z][a-z0-9_]{0,55}") || !settings.mappings().containsKey(table.database))
            throw new IllegalArgumentException("HBASE_TARGET_TABLE_INVALID");
    }
    @Override public String checkTarget(SinkSettings settings,List<TableSchema> tables)throws Exception {
        validateSink(settings);
        var login=settings.login();
        var rest=new HBaseRest(login.endpoint(),login.username(),login.credential());
        for(var table:tables)if(settings.mappings().containsKey(table.database))
            if(HBaseCellDelivery.nativeTable(table))HBaseCellDelivery.send(rest,table,outputName(settings,table),List.of());
            else HBaseSnapshotSink.checkFamily(rest,outputName(settings,table));
        return probe(login);
    }
    @Override public String outputName(SinkSettings settings,TableSchema table) {
        validateTable(settings,table);
        return HBaseRest.tablePath(settings.mappings().get(table.database),HBaseCellDelivery.nativeTable(table)?table.name:"rm_"+table.name);
    }
    @Override public String columnType(TableSchema.Column column){return "rm:data JSON";}

    @Override public Preview query(Login login, JsonNode request, int limit)
            throws Exception {
        if (limit<1 || limit>200) throw invalidRequest();
        allowFields(request, "operation", "table", "row", "family", "timestamp");
        String operation = requiredText(request, "operation");
        var rows = new ArrayList<List<String>>();
        if ("tables".equals(operation)) {
            if (request.size() != 1) throw invalidRequest();
            for (var table : hbase(login, "/").path("table")) {
                rows.add(List.of(Preview.clipCell(table.path("name").asText())));
                if (rows.size() > limit) break;
            }
            return table(List.of("table"), rows, limit);
        }
        if (!"get".equals(operation) && !"families".equals(operation)) throw invalidRequest();
        String table = requiredText(request, "table");
        if (!table.matches("(?:[A-Za-z0-9_]+:)?[A-Za-z0-9_][A-Za-z0-9_.-]*")) throw invalidRequest();
        if ("families".equals(operation)) {
            if (request.size()!=2) throw invalidRequest();
            JsonNode schema=hbase(login,"/"+segment(table)+"/schema").path("ColumnSchema");
            if (!schema.isArray()) throw invalidRequest();
            for (var item:schema) {
                rows.add(List.of(Preview.clipCell(requiredText(item,"name")),
                        Preview.clipCell(item.path("VERSIONS").asText("—")),
                        Preview.clipCell(item.path("TTL").asText("—"))));
                if (rows.size()>limit) break;
            }
            return table(List.of("family","versions","ttl_seconds"),rows,limit);
        }
        String family=request.has("family") ? requiredText(request,"family") : null;
        if (family!=null && !family.matches("[a-zA-Z0-9_.-]{1,127}")) throw invalidRequest();

        String row = requiredText(request, "row");
        // Asterisk has range semantics in the HBase REST row API. Slashes separate row/column/version.
        if (row.equals(".") || row.equals("..") || row.contains("*") || row.contains("/") || row.contains("%")) throw invalidRequest();
        if (!StandardCharsets.UTF_8.newEncoder().canEncode(row)) throw invalidRequest();
        String path = "/" + segment(table) + "/" + segment(row);
        if (request.has("timestamp")) {
            // Stargate defaults to the newest cell. Restrict the server time range first.
            long start = timestamp(request.get("timestamp"));
            if (start == Long.MAX_VALUE) throw invalidRequest();
            path += "/" + (family == null ? "" : segment(family)) + "/" + start + "," + (start + 1);
        }
        JsonNode response = hbase(login, path);
        String expected=Base64.getEncoder().encodeToString(row.getBytes(StandardCharsets.UTF_8));
        if (!response.path("Row").isArray() || response.path("Row").size()>1) throw invalidRequest();
        for (var record : response.path("Row")) {
            if (!expected.equals(record.path("key").textValue()) || !record.path("Cell").isArray())
                throw invalidRequest();
            for (var cell : record.path("Cell")) {
                byte[] column=decode(cell.path("column"));
                int separator=0;
                while (separator<column.length && column[separator]!=':') separator++;
                if (separator==0 || separator==column.length) throw invalidRequest();
                if (family!=null && !java.util.Arrays.equals(column,0,separator,
                        family.getBytes(StandardCharsets.US_ASCII),0,family.length())) continue;
                long version=timestamp(cell.path("timestamp"));
                if (request.has("timestamp") && request.get("timestamp").longValue()!=version) continue;
                decode(cell.path("$"));
                rows.add(List.of(Preview.clipCell(record.path("key").asText()), Preview.clipCell(cell.path("column").asText()),
                        cell.path("timestamp").asText(), Preview.clipCell(cell.path("$").asText())));
                if (rows.size() > limit) return table(List.of("row_base64", "column_base64", "timestamp", "value_base64"), rows, limit);
            }
        }
        return table(List.of("row_base64", "column_base64", "timestamp", "value_base64"), rows, limit);
    }

    private static long timestamp(JsonNode value) {
        if (!value.isIntegralNumber() || !value.canConvertToLong() || value.longValue()<0) throw invalidRequest();
        return value.longValue();
    }

    private static byte[] decode(JsonNode value) {
        if (!value.isTextual()) throw invalidRequest();
        try { return Base64.getDecoder().decode(value.textValue()); }
        catch (IllegalArgumentException malformed) { throw invalidRequest(); }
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
            throw invalidRequest();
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
}
