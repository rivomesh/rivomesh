package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.ConnectorCapability;
import io.github.rivomesh.api.NativeSnapshotProvider;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static java.util.Map.entry;

public class OpenSearchSnapshotProvider implements NativeSnapshotProvider, io.github.rivomesh.api.ReplicationProfile.KeyedTarget, io.github.rivomesh.api.FidelityProvider {
    @Override public java.util.Optional<Description> describe(Scope scope) {
        var profile=profile();
        if (!scope.product().equals(profile.product()) || !scope.version().equals(profile.id())
                || !scope.stableResourceId().equals(profile.id()) || !"PAIR".equals(scope.dialect())
                || !"SINGLE".equals(scope.topology()) || !"1".equals(scope.revision())) return java.util.Optional.empty();
        return java.util.Optional.of(new Description(1,scope,new Descriptor("PAIR",profile.product(),
                profile.id(),"index",Map.of("peer",profile.product()),List.of(),"JSON")));
    }

    @Override public boolean workspaceMetrics() { return true; }
    private static final Profile PROFILE = new Profile("OPENSEARCH", "opensearch-snapshot", "OPENSEARCH",
            "OPENSEARCH INDEX", Workspace.SELECT);
    private static final int CELL_LIMIT = 8_192;

    @Override public Profile profile() { return PROFILE; }

    @Override public String peerProduct(ConnectorCapability.Role role) { return "POSTGRESQL"; }

    @Override public ConsoleBrand consoleBrand() {
        return new ConsoleBrand("OpenSearch", "SEARCH", "https://opensearch.org/", "META-INF/rivomesh/opensearch.png", false);
    }

    @Override public List<WorkspaceExample> workspaceExamples() {
        return List.of(
                new WorkspaceExample(new LocalizedText("索引列表","List indexes"), "{\"operation\":\"indices\"}"),
                new WorkspaceExample(new LocalizedText("集群健康","Cluster health"), "{\"operation\":\"health\"}"),
                new WorkspaceExample(new LocalizedText("索引统计","Index stats"), "{\"operation\":\"stats\",\"index\":\"example\"}"),
                new WorkspaceExample(new LocalizedText("解析索引与别名","Resolve index or alias"), "{\"operation\":\"resolve\",\"index\":\"example\"}"),
                new WorkspaceExample(new LocalizedText("文档版本","Document revision"), "{\"operation\":\"document\",\"index\":\"example\",\"id\":\"0\"}"),
                new WorkspaceExample(new LocalizedText("字段映射","Mapping"), "{\"operation\":\"mapping\",\"index\":\"example\"}"),
                new WorkspaceExample(new LocalizedText("文档分页","Document page"), "{\"operation\":\"search\",\"index\":\"example\",\"from\":0}"),
                new WorkspaceExample(new LocalizedText("精确匹配","Exact match"),
                        "{\"operation\":\"search\",\"index\":\"example\",\"term\":{\"status\":\"active\"}}"));
    }

    @Override public ConsoleHints consoleHints() {
        return new ConsoleHints("https://opensearch.example:9200", List.of("http://", "https://"), true,
                OpenSearchSnapshotSink.PREFIX_PATTERN, "OPENSEARCH_TARGET_PREFIX_REQUIRED", "{ \"operation\": \"indices\" }",
                Map.ofEntries(
                        entry("sourceRequirements", new LocalizedText(
                                "选择 OpenSearch 2.19 REST 连接和实体索引。全量写入 PostgreSQL，保留原始文档 ID 与 JSON。",
                                "Select an OpenSearch 2.19 REST connection and concrete indexes. The full load to PostgreSQL preserves document IDs and original JSON.")),
                        entry("sourceSelection", new LocalizedText(
                                "源索引范围",
                                "Source index scope")),
                        entry("targetMapping", new LocalizedText(
                                "索引别名前缀",
                                "Index alias prefix")),
                        entry("targetHelp", new LocalizedText(
                                "使用 PostgreSQL 的 doc_id 文本主键和非空 document JSONB 列。按源端要求设置发布及完整行镜像。全量封存后通过「前缀__表名」查询。",
                                "Use PostgreSQL tables with a doc_id text primary key and a non-null document JSONB column. Configure the publication and full replica identity. After the full load, query prefix__table.")),
                        entry("sourceEndpoint", new LocalizedText(
                                "OpenSearch REST 地址",
                                "OpenSearch REST endpoint")),
                        entry("workspaceHelp", new LocalizedText(
                                "OpenSearch 支持单个索引的只读 SELECT。也可用 indices 列出索引和别名，或提交 {\"operation\":\"search\",\"index\":\"索引名\"} 预览文档。mapping 查看字段，search 支持单字段 term 和从 0 开始的 from 偏移。使用 document 时可传入 resolve 返回的 uuid 核对索引。",
                                "OpenSearch supports read-only SELECT against one index. Use indices to list indexes and aliases, or submit {\"operation\":\"search\",\"index\":\"name\"} to preview documents. Pass the uuid from resolve to document to detect index changes. Use mapping for fields or search with a single-field term and zero-based from offset."))),
                Map.ofEntries(
                        entry("OPENSEARCH_BINDING_CHANGED", new LocalizedText("索引或别名指向已变化，请重新解析索引。","Index binding changed. Resolve it again.")),
                        entry("OPENSEARCH_TARGET_DOCUMENT_TABLE_REQUIRED", new LocalizedText(
                                "目标需要两个字段，doc_id（文本主键）和 document（非空 JSONB 对象）。",
                                "Choose tables with a doc_id text primary key and a non-null document JSONB object.")),
                        entry("OPENSEARCH_TARGET_PREFIX_REQUIRED", new LocalizedText(
                                "请输入 1–31 位的索引前缀，使用小写字母开头，后续仅允许小写字母和数字。",
                                "Enter 1–31 lowercase letters or digits, starting with a letter.")),
                        entry("OPENSEARCH_SOURCE_CONCRETE_INDEX_REQUIRED", new LocalizedText(
                                "请选择启用 _source 的实体索引。",
                                "Select a concrete index with _source enabled.")),
                        entry("OPENSEARCH_TARGET_ALIAS_IN_USE", new LocalizedText(
                                "该别名已被其他索引占用。请使用新的独立前缀。",
                                "The alias is used by a different index. Use a separate prefix.")),
                        entry("OPENSEARCH_TARGET_NAMESPACE_IN_USE", new LocalizedText(
                                "该索引前缀已由其他任务占用。请核对任务归属或使用新前缀。",
                                "Another task owns this prefix. Verify ownership or use a new prefix.")),
                        entry("OPENSEARCH_PERMISSION_DENIED", new LocalizedText(
                                "请核对 REST 账号以及索引目录、读写和发布别名权限。",
                                "Check the REST account’s catalog, index and alias privileges.")),
                        entry("OPENSEARCH_219_REQUIRED", new LocalizedText(
                                "请选择 OpenSearch 2.19 的 REST 地址。",
                                "Choose an OpenSearch 2.19 REST endpoint.")),
                        entry("OPENSEARCH_WORKSPACE_SELECT_REQUIRED", new LocalizedText(
                                "请输入一条带 FROM 的只读 SELECT。可以使用 WHERE、GROUP BY、ORDER BY 或 LIMIT。",
                                "Enter one read-only SELECT with FROM. WHERE, GROUP BY, ORDER BY and LIMIT are supported.")),
                        entry("OPENSEARCH_WORKSPACE_INDEX_REQUIRED", new LocalizedText(
                                "请指定一个实体索引或业务别名。带连字符的名称需要双引号或反引号。",
                                "Choose one concrete index or business alias. Quote hyphenated names.")),
                        entry("OPENSEARCH_BULK_DOCUMENT_REJECTED", new LocalizedText(
                                "目标拒绝了批量写入中的文档。请检查字段类型和索引映射。",
                                "OpenSearch rejected a document in the bulk request. Review field types and index mappings."))));
    }

    @Override public CatalogEvidence catalogEvidence(ConnectorCapability.Role role) {
        return switch (role) {
            case SOURCE -> new CatalogEvidence(ConnectorCapability.Status.VERIFIED,
                    "OpenSearch 2.19.3 to PostgreSQL 17.12: consistent document-index snapshots and restart after capture from both local and PostgreSQL journals. Published I/U/D requires a frozen baseline and rm_feed_<index>.",
                    "OpenSearch 2.19.3 到 PostgreSQL 17.12 已验证实体索引的一致性全量，保留原文档 ID 和 JSON，支持从本地或 PostgreSQL 日志重启恢复。 增删改需冻结基线并由上游发布到 rm_feed_<index>。",
                    List.of(new ConnectorCapability.Profile("2.19.3", "REST_INDEX_TO_POSTGRESQL",
                            List.of(ConnectorCapability.Mode.SNAPSHOT,ConnectorCapability.Mode.INCREMENTAL))));
            case SINK -> new CatalogEvidence(ConnectorCapability.Status.VERIFIED,
                    "PostgreSQL 17.12 document tables to OpenSearch 2.19.3. Verified bulk writes, sealing before alias publication and recovery after interrupted journal acknowledgments.",
                    "PostgreSQL 17.12 文档表到 OpenSearch 2.19.3 已验证批量写入、索引封存后发布别名，以及日志确认中断后恢复。",
                    List.of(new ConnectorCapability.Profile("2.19.3", "POSTGRESQL_DOCUMENT_TABLE_TO_SEALED_INDEX",
                            List.of(ConnectorCapability.Mode.SNAPSHOT))));
            case JOURNAL -> null;
        };
    }

    @Override public void validateEndpoint(String endpoint) { OpenSearchHttp.address(endpoint); }

    @Override public void validateSource(SourceSettings settings) {
        if (settings.clusterId() == null || !settings.clusterId().matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}"))
            throw new IllegalArgumentException("OPENSEARCH_SOURCE_CONFIGURATION_INVALID");
        validateEndpoint(settings.login().endpoint());
        var indexes = settings.sourceTables().getOrDefault(OpenSearchSnapshotSource.SCOPE, List.of());
        if (!List.of(OpenSearchSnapshotSource.SCOPE).equals(settings.namespaces())
                || indexes.isEmpty() || indexes.stream().anyMatch(name -> !OpenSearchHttp.index(name)))
            throw new IllegalArgumentException("OPENSEARCH_SOURCE_SELECT_INDEX");
    }

    @Override public String sinkChangeProtocol() { return "KEYED_PUBLICATION_V1"; }

    @Override public void validateSink(SinkSettings settings) {
        validateEndpoint(settings.login().endpoint());
        if (settings.mappings().size() != 1 || !"sync_meta".equals(settings.metadataNamespace())
                || !OpenSearchSnapshotSink.prefix(prefix(settings)))
            throw new IllegalArgumentException("OPENSEARCH_TARGET_PREFIX_REQUIRED");
    }

    @Override public SourceAdapter openSource(SourceSettings settings) throws Exception {
        validateSource(settings);
        return new OpenSearchSnapshotSource(settings,profile().product(),server(settings.login()));
    }

    @Override public String changeProtocol() { return SearchChangeFeed.PROTOCOL; }

    @Override public void validateChanges(SourceSettings settings) {
        validateSource(settings);
        if (settings.sourceTables().size()!=1 || settings.sourceTables().get("indices").size()!=1)
            throw new IllegalArgumentException("CATALOG_CHANGE_TABLE_REQUIRED");
    }

    @Override public SourceAdapter openChanges(SourceSettings settings) throws Exception {
        validateChanges(settings);
        return new PublishedAppendSource(openSource(settings),settings.clusterId(),1000,
                new SearchChangeFeed(server(settings.login())));
    }

    @Override public SinkAdapter openSink(SinkSettings settings, PublicationStore store) throws Exception {
        validateSink(settings);
        return new OpenSearchSnapshotSink(settings, store,server(settings.login()));
    }

    @Override public void validateTable(SinkSettings settings, TableSchema table) {
        OpenSearchSnapshotSink.validateTable(table);
    }

    @Override public String checkTarget(SinkSettings settings, List<TableSchema> tables) throws Exception {
        validateSink(settings);
        for (var table : tables) if (settings.mappings().containsKey(table.database)) validateTable(settings, table);
        return consoleBrand().name()+" " + server(settings.login()).cluster().version();
    }

    @Override public String outputName(SinkSettings settings, TableSchema table) {
        return prefix(settings) + "__" + table.name;
    }

    @Override public String columnType(TableSchema.Column column) {
        return column.type == TableSchema.Type.JSON ? "JSON" : "KEYWORD";
    }

    @Override public String probe(Login login) throws Exception {
        return server(login).cluster().version();
    }

    @Override public List<CatalogItem> catalog(Login login, CatalogSelection selection) throws Exception {
        if (selection.schema() != null || selection.table() != null
                || selection.catalog() != null && !OpenSearchSnapshotSource.SCOPE.equals(selection.catalog()))
            throw new IllegalArgumentException("CONNECTION_EXPLORER_SELECTION_INVALID");
        var server = server(login);
        server.cluster();
        var names = selection.catalog() == null ? List.of(OpenSearchSnapshotSource.SCOPE) : server.indices(false);
        return names.stream().filter(name -> selection.after() == null || name.compareTo(selection.after()) > 0)
                .limit(selection.limit() + 1L).map(name -> new CatalogItem(name,
                        selection.catalog() == null ? null : "TABLE", null)).toList();
    }

    private record Target(String name,String uuid) {}

    private static Target resolve(OpenSearchHttp server,String index) throws Exception {
        var result = server.json("GET","/"+index,null);
        if (!result.isObject() || result.size()!=1) throw invalid();
        String name=result.fieldNames().next();
        var metadata=result.get(name);
        String uuid=metadata.at("/settings/index/uuid").textValue();
        if (!OpenSearchHttp.index(name) || uuid==null || uuid.isBlank()
                || !index.equals(name) && !metadata.path("aliases").has(index)) throw invalid();
        return new Target(name,uuid);
    }

    @Override public Preview query(Login login, JsonNode request, int limit) throws Exception {
        if (!request.isObject() || limit < 1 || limit > 200) throw invalid();
        String operation = argument(request, "operation");
        var server = server(login);
        if ("health".equals(operation) && request.size()==1) {
            server.checkWorkspace();
            return metrics(limit,server.json("GET","/_cluster/health",null),
                    "status","number_of_nodes","number_of_data_nodes","active_primary_shards","active_shards",
                    "relocating_shards","initializing_shards","unassigned_shards","number_of_pending_tasks","active_shards_percent_as_number");
        }
        if ("nodes".equals(operation) && request.size()==1) {
            return statusRows(server,"/_cat/nodes",List.of("name","cpu","heap.percent","ram.percent","disk.avail","load_1m","node.role","master"),limit);
        }
        if ("indices".equals(operation)) {
            io.github.rivomesh.api.DataWorkspaceProvider.allowFields(request,"operation","after");
            String after=request.has("after")?argument(request,"after"):"";
            if(!after.isEmpty() && !OpenSearchHttp.index(after)) throw invalid();
            server.checkWorkspace();
            return preview(List.of("index"), server.indices(true).stream().filter(name->name.compareTo(after)>0).limit(limit + 1L).map(List::of).toList(), limit);
        }
        String index = argument(request, "index");
        if (!OpenSearchHttp.index(index)) throw invalid();
        if ("aggregate".equals(operation)) return SearchWorkspaceAggregation.run(server,index,request,limit);
        if ("resolve".equals(operation) || "document".equals(operation)) {
            boolean document = "document".equals(operation);
            if (document) io.github.rivomesh.api.DataWorkspaceProvider.allowFields(request,"operation","index","id","uuid");
            else if (request.size()!=2) throw invalid();
            server.checkWorkspace();
            var target = resolve(server,index);
            if (!document)
                return new Preview(List.of("requested","index","uuid","alias"),List.of(List.of(
                        index,target.name(),target.uuid(),Boolean.toString(!index.equals(target.name())))),false);
            if (request.has("uuid") && !target.uuid().equals(argument(request,"uuid"))) throw new IllegalArgumentException("OPENSEARCH_BINDING_CHANGED");
            String id = argument(request,"id");
            // Keep the original alias and its filter. A direct document GET would discard the filter.
            var response = server.json("POST","/"+index+"/_search",Map.of("size",1,"seq_no_primary_term",true,
                    "query",Map.of("ids",Map.of("values",List.of(id)))));
            OpenSearchHttp.completeSearch(response);
            if (!target.equals(resolve(server,index))) throw new IllegalArgumentException("OPENSEARCH_BINDING_CHANGED");
            var rows = new ArrayList<List<String>>();
            boolean clipped = false;
            for (var hit:response.path("hits").path("hits")) {
                if (!rows.isEmpty() || !target.name().equals(hit.path("_index").textValue())
                        || !id.equals(hit.path("_id").textValue()) || !hit.path("_seq_no").isIntegralNumber()
                        || !hit.path("_primary_term").isIntegralNumber()) throw invalid();
                String source = hit.path("_source").toString();
                clipped = source.length()>Preview.CELL_LIMIT;
                rows.add(List.of(target.name(),target.uuid(),id,hit.get("_seq_no").asText(),
                        hit.get("_primary_term").asText(),Preview.clipCell(source)));
            }
            return new Preview(List.of("_index","uuid","_id","_seq_no","_primary_term","_source"),List.copyOf(rows),clipped);
        }
        if ("shards".equals(operation) && request.size()==2) {
            return statusRows(server,"/_cat/shards/"+index,List.of("index","shard","prirep","state","docs","store","node"),limit);
        }
        if ("stats".equals(operation) && request.size()==2) {
            server.checkWorkspace();
            if(!resolve(server,index).name().equals(index)) throw invalid();
            var stats=server.json("GET","/"+index+"/_stats/docs,store,indexing,search?level=cluster",null);
            if(stats.path("_shards").path("failed").asInt(-1)!=0) throw invalid();
            return metrics(limit,stats.path("_all"),"primaries/docs/count","primaries/docs/deleted","primaries/store/size_in_bytes",
                    "total/store/size_in_bytes","total/indexing/index_total","total/indexing/index_time_in_millis",
                    "total/search/query_total","total/search/query_time_in_millis","total/search/query_current");
        }
        if ("mapping".equals(operation) && request.size()==2) {
            server.checkWorkspace();
            var mapping = server.json("GET", "/" + index + "/_mapping", null);
            if (!mapping.isObject() || mapping.size()!=1)
                throw OpenSearchHttp.failure("OPENSEARCH_RESPONSE_INVALID",false);
            var properties = mapping.elements().next().path("mappings").path("properties");
            var rows = new ArrayList<List<String>>();
            for (var entries=properties.fields(); entries.hasNext() && rows.size()<=limit;) {
                var entry=entries.next();
                rows.add(List.of(Preview.clipCell(entry.getKey()), entry.getValue().path("type").asText("object")));
            }
            return preview(List.of("field","type"),rows,limit);
        }
        if (!"search".equals(operation)) throw invalid();
        var search=SearchWorkspaceQuery.parse(request,limit);
        int page=search.size();
        server.checkWorkspace();
        var hits=server.search(index,page+1,search.from(),search.query(),search.sort());
        var rows = new ArrayList<List<String>>();
        boolean clipped = false;
        for (var hit : hits) {
            if (rows.size()==page) { clipped=true; break; }
            String source=hit.path("_source").toString();
            String display=Preview.clipCell(source);
            clipped |= !source.equals(display);
            rows.add(List.of(hit.path("_id").asText(),display));
        }
        return new Preview(List.of("_id","_source"),List.copyOf(rows),clipped);
    }

    private static Preview statusRows(OpenSearchHttp server,String path,List<String> columns,int limit) throws Exception {
        server.checkWorkspace();
        var data=server.json("GET",path+"?format=json&bytes=b&h="+String.join(",",columns),null);
        if(!data.isArray()) throw invalid();
        var rows=new ArrayList<List<String>>();
        for(var row:data) {
            rows.add(columns.stream().map(k->Preview.clipCell(row.path(k).asText(""))).toList());
            if(rows.size()>limit) break;
        }
        return preview(columns,rows,limit);
    }

    private static Preview metrics(int limit,JsonNode data,String... fields) {
        var rows=new ArrayList<List<String>>();
        for(var field:fields) {
            var value=data.at("/"+field);
            if(value.isNumber() || value.isTextual()) rows.add(List.of(field,Preview.clipCell(value.asText())));
        }
        if(rows.isEmpty()) throw invalid();
        return preview(List.of("metric","value"),rows,limit);
    }

    @Override public boolean validObject(String name) { return OpenSearchHttp.index(name); }

    @Override public Preview select(Login login, String boundedSql, int limit) throws Exception {
        var server = server(login);
        server.cluster();
        var response = server.json("POST", "/_plugins/_sql?format=jdbc", Map.of("query", boundedSql));
        return sqlResult(response.path("schema"), response.path("datarows"), limit);
    }

    protected static Preview sqlResult(JsonNode schema, JsonNode records, int limit) throws Exception {
        if (!schema.isArray() || schema.isEmpty() || schema.size() > 128 || !records.isArray())
            throw OpenSearchHttp.failure("OPENSEARCH_RESPONSE_INVALID", false);
        var columns = new ArrayList<String>();
        for (var field : schema) columns.add(bounded(field.path("alias").asText(field.path("name").asText())));
        var rows = new ArrayList<List<String>>();
        for (var record : records) {
            if (!record.isArray() || record.size() != columns.size())
                throw OpenSearchHttp.failure("OPENSEARCH_RESPONSE_INVALID", false);
            var row = new ArrayList<String>();
            for (var value : record) row.add(value.isNull() ? null : bounded(value.isTextual() ? value.asText() : value.toString()));
            rows.add(Collections.unmodifiableList(row));
            if (rows.size() > limit) break;
        }
        return preview(columns, rows, limit);
    }

    private static String prefix(SinkSettings settings) { return settings.mappings().values().iterator().next(); }

    protected OpenSearchHttp server(Login login) {
        return new OpenSearchHttp(login.endpoint(), login.username(), login.credential());
    }

    private static Preview preview(List<String> columns, List<List<String>> rows, int limit) {
        return new Preview(columns, List.copyOf(rows.subList(0, Math.min(rows.size(), limit))), rows.size() > limit);
    }

    private static String bounded(String text) {
        return text == null || text.length() <= CELL_LIMIT ? text : text.substring(0, CELL_LIMIT);
    }

    private static String argument(JsonNode request, String field) {
        String value = request.path(field).textValue();
        if (value == null || value.isEmpty() || value.length() > 512 || value.chars().anyMatch(Character::isISOControl))
            throw invalid();
        return value;
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("DATA_WORKSPACE_REQUEST_INVALID");
    }
}
