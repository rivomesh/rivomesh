package io.github.rivomesh.nebula;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.NativeSnapshotProvider.SourceSettings;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.*;
import java.util.*;
import static io.github.rivomesh.nebula.GraphSession.*;

final class GraphSource extends CatalogSnapshotAdapter {
    private final String space;
    private final List<String> objects;

    GraphSource(SourceSettings settings) throws Exception {
        super("NEBULAGRAPH",settings);
        space = settings.namespaces().getFirst();
        objects = settings.sourceTables().get(space).stream().sorted().toList();
        baseline = position();
    }

    static boolean object(String name) {
        return name!=null && (name.startsWith("tag_") && !name.startsWith("tag_rm_feed_") && valid(name.substring(4))
                || name.startsWith("edge_") && valid(name.substring(5)));
    }

    static String definition(String name) {
        if (!object(name)) throw new IllegalArgumentException("NEBULA_NAME_INVALID");
        return name.startsWith("tag_") ? "TAG "+quote(name.substring(4)) : "EDGE "+quote(name.substring(5));
    }

    @Override protected String identity() throws Exception {
        try (var graph = new GraphSession(settings.login())) {
            if (settings.expectedVersion()!=null) {
                var hosts=graph.rows("SHOW HOSTS GRAPH");
                if(hosts.isEmpty() || hosts.stream().anyMatch(h->!settings.expectedVersion().equals(h.path(5).asText())))
                    throw new IllegalStateException("NEBULA_VERSION_MISMATCH");
            }
            var id = new ArrayList<Object>();
            id.add(settings.login().endpoint());
            id.add(graph.space(space));
            if(settings.sameProduct()){
                var replica=GraphReplica.inspect(graph,space,true);
                if(!objects.equals(List.of("tag_"+replica.tag())))throw GraphReplica.invalid();
                id.add(replica.signature());
            }
            graph.use(space);
            for (String name : objects) {
                id.add(name);
                id.add(graph.rows("SHOW CREATE "+definition(name)));
            }
            return Codec.encode(id);
        }
    }

    @Override public List<TableSchema> discover() {
        var tables = new ArrayList<TableSchema>();
        for (String object : objects) {
            var t = new TableSchema();
            t.id = TableSchema.identity(settings.clusterId(),space,object);
            t.database = space;
            t.name = object;
            t.sourceEngine = type();
            for (String field : List.of("entity_id",settings.sameProduct()?"graph_image":"properties")) {
                var c = new TableSchema.Column();
                c.name = field;
                c.type = field.equals("entity_id") ? TableSchema.Type.STRING : TableSchema.Type.JSON;
                c.nullable = false;
                t.columns.add(c);
            }
            t.primaryKey.add("entity_id");
            t.validate();
            tables.add(t);
        }
        return tables;
    }

    // Explicit properties avoid mixing attributes from other tags on a multi-tag vertex.
    static List<List<String>> page(GraphSession graph,String name,long offset,int limit) throws Exception {
        String definition = definition(name);
        boolean vertex = name.startsWith("tag_");
        String label = definition.substring(definition.indexOf(' ')+1);
        String key = vertex ? "id(v) AS vid" : "src(e) AS s,dst(e) AS d,rank(e) AS r";
        String sorted = vertex ? "vid" : "s,d,r";
        var fields = new ArrayList<String>();
        var query = new StringBuilder(vertex ? "MATCH (v:"+label+")" : "MATCH ()-[e:"+label+"]->()");
        query.append(" RETURN ").append(key);
        for (var row : graph.rows("DESCRIBE "+definition)) {
            String field = row.get(0).textValue();
            query.append(vertex ? ",v."+label+"." : ",e.").append(quote(field)).append(" AS p").append(fields.size());
            fields.add(field);
        }
        query.append(" ORDER BY ").append(sorted).append(" SKIP ").append(offset).append(" LIMIT ").append(limit);
        var result = new ArrayList<List<String>>();
        for (var row : graph.rows(query.toString())) {
            int keys = vertex ? 1 : 3;
            if (row.size()!=keys+fields.size()) throw new IllegalStateException("NEBULA_RESULT_INVALID");
            var id = Codec.JSON.createArrayNode();
            for (int i=0;i<keys;i++) {
                if (!row.get(i).isTextual() && !row.get(i).isIntegralNumber()) throw new IllegalStateException("NEBULA_RESULT_INVALID");
                id.add(row.get(i));
            }
            var props = Codec.JSON.createObjectNode();
            for (int i=0;i<fields.size();i++) props.set(fields.get(i),row.get(keys+i));
            result.add(List.of(id.toString(),props.toString()));
        }
        return result;
    }

    @Override public Snapshot snapshot(TableSchema table) throws Exception {
        if (!space.equals(table.database) || !objects.contains(table.name)) throw new IllegalArgumentException("NEBULA_NAME_INVALID");
        validateFailover(baseline,List.of());
        return new Snapshot() {
            long offset;
            boolean finished;
            public SourcePosition baseline() { return baseline; }
            public List<List<Cell>> next(int max) throws Exception {
                if (max<1) throw new IllegalArgumentException("NEBULA_RESULT_INVALID");
                if (finished) return List.of();
                int count = Math.min(256,max);
                try (var graph = new GraphSession(settings.login())) {
                    graph.use(space);
                    if(settings.sameProduct()){
                        var replica=GraphReplica.inspect(graph,space,true);
                        var row=replica.snapshot(settings.login(),space);
                        validateFailover(baseline,List.of());
                        finished=true;
                        return List.of(List.of(Cell.value(row.getFirst()),Cell.value(row.getLast())));
                    }
                    var rows = page(graph,table.name,offset,count);
                    offset += rows.size();
                    if (rows.size()<count) {
                        validateFailover(baseline,List.of());
                        finished = true;
                    }
                    return rows.stream().map(row->List.of(Cell.value(row.get(0)),Cell.value(row.get(1)))).toList();
                }
            }
            public void close() { finished=true; }
        };
    }

    PublishedBatchFeed feed() {
        return new PublishedBatchFeed() {
            @Override protected JsonNode fetch(TableSchema table,String record) throws Exception {
                try (var graph = new GraphSession(settings.login())) {
                    graph.use(space);
                    if (!record.matches("[A-Za-z0-9_-]{1,90}")) throw new IllegalStateException("SOURCE_LOG_GAP");
                    var result = graph.run("FETCH PROP ON "+quote("rm_feed_"+table.name)
                            +" \""+record+"\" YIELD properties(vertex).payload");
                    var rows = GraphSession.rows(result);
                    if (rows.size()!=1 || !rows.getFirst().path(0).isTextual()) throw new IllegalStateException("SOURCE_LOG_GAP");
                    return Codec.JSON.readTree(rows.getFirst().get(0).textValue());
                }
            }
        };
    }
    @Override public void requireSeparateDatabase(String driver,String url,String username,String password) {}
    @Override public void close() {}
}
