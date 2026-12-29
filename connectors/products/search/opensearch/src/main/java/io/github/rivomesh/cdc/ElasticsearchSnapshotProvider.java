package io.github.rivomesh.cdc;

import io.github.rivomesh.api.ConnectorCapability;
import java.util.*;

public final class ElasticsearchSnapshotProvider extends OpenSearchSnapshotProvider {
    @Override public Profile profile(){
        return new Profile("ELASTICSEARCH","elasticsearch-snapshot","ELASTICSEARCH","ELASTICSEARCH INDEX",Workspace.SELECT);
    }
    @Override public ConsoleBrand consoleBrand(){
        return new ConsoleBrand("Elasticsearch","SEARCH","https://www.elastic.co/elasticsearch/",
                "META-INF/rivomesh/elasticsearch.png",false);
    }
    @Override protected OpenSearchHttp server(Login login){
        return new OpenSearchHttp(login.endpoint(),login.username(),login.credential(),true);
    }
    @Override public Preview select(Login login, String boundedSql, int limit) throws Exception {
        var client = server(login);
        client.checkWorkspace();
        var result = client.json("POST", "/_sql?format=json",
                Map.of("query", boundedSql, "fetch_size", limit + 1, "columnar", false));
        String cursor = result.path("cursor").textValue();
        try {
            var page = sqlResult(result.path("columns"), result.path("rows"), limit);
            return cursor == null ? page : new Preview(page.columns(), page.rows(), true);
        } finally {
            if (cursor != null) client.json("POST", "/_sql/close", Map.of("cursor", cursor));
        }
    }
    @Override public ConsoleHints consoleHints(){
        var base=super.consoleHints();
        var labels=new LinkedHashMap<String,LocalizedText>();
        base.labels().forEach((k,v)->labels.put(k,new LocalizedText(localize(v.zh()),localize(v.en()))));
        return new ConsoleHints("https://elasticsearch.example:9200",base.endpointPrefixes(),true,
                base.mappingPattern(),"ELASTICSEARCH_TARGET_PREFIX_REQUIRED",base.workspaceExample(),labels,
                Map.of("ELASTICSEARCH_817_REQUIRED",new LocalizedText("请选择 Elasticsearch 8.17 REST 地址。","Choose Elasticsearch 8.17 REST.")));
    }
    private static String localize(String text){return text.replace("OpenSearch","Elasticsearch").replace("2.19","8.17");}
    @Override public CatalogEvidence catalogEvidence(ConnectorCapability.Role role){
        if(role==ConnectorCapability.Role.JOURNAL)return null;
        boolean source=role==ConnectorCapability.Role.SOURCE;
        return new CatalogEvidence(ConnectorCapability.Status.VERIFIED,
                source?"Elasticsearch 8.17 to PostgreSQL. Frozen index and published document changes require rm_feed_<index>. No automatic capture of unpublished writes."
                      :"PostgreSQL document snapshot to Elasticsearch 8.17 via bulk writes and alias publication.",
                source?"Elasticsearch 8.17 全量到 PostgreSQL。增量需冻结基线并发布 rm_feed_索引名，不捕获未发布的操作。"
                      :"PostgreSQL 文档表全量写入 Elasticsearch 8.17，批量写入后发布别名。",List.of(new ConnectorCapability.Profile("8.17.4",source?"REST_INDEX_TO_POSTGRESQL":"POSTGRESQL_DOCUMENT_TABLE_TO_SEALED_INDEX",source?List.of(ConnectorCapability.Mode.SNAPSHOT,ConnectorCapability.Mode.INCREMENTAL):List.of(ConnectorCapability.Mode.SNAPSHOT))));
    }
}
