import io.github.rivomesh.DatabaseStructure;
import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.IndexPolicy;
import io.github.rivomesh.cdc.JdbcSink;
import io.github.rivomesh.cdc.TableSchema;
import io.github.rivomesh.cdc.TargetProduct;

import java.util.List;
import java.util.Map;

class ModeledGsiNative {
    public static void main(String[] arguments) throws Exception {
        var settings = new JdbcSink.Settings();
        settings.url = arguments[0];
        settings.username = "sync_test";
        settings.password = System.getenv("RM_INDEX_TARGET_PASSWORD");
        settings.driver = "io.github.rivomesh.gaussdb.jdbc.Driver";
        settings.product = TargetProduct.fromName("GAUSS");
        settings.pipelineId = "modeled-gsi";
        settings.id = "gauss";
        settings.generation = "model-fixture";
        settings.fingerprint = Codec.sha256(settings.pipelineId);
        settings.metadataSchema = "modeled_gsi_meta";
        settings.databases.put("allowed", "modeled_gsi");
        settings.databases.put("blocked", "blocked_gsi");

        var business = table("allowed", false, List.of("email"));
        var decision = IndexPolicy.plan(business, settings.product, settings.uniquePolicy).getFirst();
        require("REPLACE_GSI".equals(decision.action) && !decision.unique);

        try (var sink = new JdbcSink(settings)) {
            sink.activate(1);
            sink.prepare(1, business);
            sink.prepare(1, business);
            requireRefusal(sink, table("blocked", false, List.of("customer_id", "tenant_id")));
            requireRefusal(sink, table("blocked", true, List.of("tenant_id", "customer_id")));
        }

        try (var connection = JdbcConnections.open(settings.driver, settings.url, settings.username, settings.password);
             var query = connection.prepareStatement("""
                     SELECT k.relname, k.relkind, m.amname,
                         CASE WHEN i.indisprimary THEN 1 ELSE 0 END,
                         CASE WHEN i.indisunique THEN 1 ELSE 0 END,
                         pg_get_indexdef(i.indexrelid,1,true),
                         CASE WHEN i.indnatts>1 THEN pg_get_indexdef(i.indexrelid,2,true) ELSE '' END
                     FROM pg_catalog.pg_index i
                     JOIN pg_catalog.pg_class t ON t.oid=i.indrelid
                     JOIN pg_catalog.pg_namespace n ON n.oid=t.relnamespace
                     JOIN pg_catalog.pg_class k ON k.oid=i.indexrelid
                     JOIN pg_catalog.pg_am m ON m.oid=k.relam
                     WHERE n.nspname='modeled_gsi' AND t.relname='customers'
                     ORDER BY i.indisprimary DESC
                     """)) {
            try (var rows = query.executeQuery()) {
                require(rows.next() && rows.getInt(4) == 1 && rows.getInt(5) == 1
                        && "tenant_id".equals(rows.getString(6)) && "customer_id".equals(rows.getString(7)));
                require(rows.next() && decision.targetName.equals(rows.getString(1)) && "i".equals(rows.getString(2))
                        && List.of("btree", "ubtree").contains(rows.getString(3))
                        && rows.getInt(4) == 0 && rows.getInt(5) == 0 && "email".equals(rows.getString(6))
                        && !rows.next());
            }
            try (var statement = connection.createStatement();
                 var rows = statement.executeQuery("SELECT 1 FROM pg_namespace WHERE nspname='blocked_gsi'")) {
                require(!rows.next());
            }
        }
        verifyStructure(settings, decision.targetName);
    }

    private static void verifyStructure(JdbcSink.Settings settings, String expectedIndex) throws Exception {
        var config = new PipelineConfig();
        config.databases.add("allowed");
        var target = new PipelineConfig.Target();
        target.product = TargetProduct.fromName("GAUSS");
        target.id = settings.id;
        target.url = settings.url;
        target.username = settings.username;
        target.password = settings.password;
        target.mappings.put("allowed", "modeled_gsi");
        config.targets.add(target);
        var row = DatabaseStructure.read(config,
                new DatabaseStructure.Selection(target.id, "modeled_gsi", "customers", null));
        var table = (Map<?, ?>) row.get("table");
        var keys = (List<?>) table.get("primaryKeys");
        require(keys.size() == 2 && keys.stream().map(key -> (Map<?, ?>) key)
                .map(key -> List.of(key.get("column"), key.get("position"))).collect(java.util.stream.Collectors.toSet())
                .equals(java.util.Set.of(List.of("tenant_id", "1"), List.of("customer_id", "2"))));
        var indexes = (List<?>) table.get("indexes");
        require(indexes.stream().map(index -> (Map<?, ?>) index)
                .anyMatch(index -> expectedIndex.equals(index.get("name")) && "email".equals(index.get("column"))
                        && Boolean.FALSE.equals(index.get("unique"))));
    }

    private static TableSchema table(String database, boolean primary, List<String> indexColumns) {
        var table = new TableSchema();
        table.database = database;
        table.name = "customers";
        table.id = TableSchema.identity(database, "", table.name);
        table.primaryKey.addAll(List.of("tenant_id", "customer_id"));
        for (String name : List.of("tenant_id", "customer_id", "email")) {
            var column = new TableSchema.Column();
            column.name = name;
            column.type = "email".equals(name) ? TableSchema.Type.STRING : TableSchema.Type.INT64;
            column.nullable = "email".equals(name);
            column.length = column.nullable ? 64 : 0;
            table.columns.add(column);
        }
        var index = new TableSchema.Index();
        index.method = "GSI";
        index.name = "global_key";
        index.primary = primary;
        index.unique = true;
        index.columns.addAll(indexColumns);
        table.indexes.add(index);
        return table;
    }

    private static void requireRefusal(JdbcSink sink, TableSchema table) throws Exception {
        try {
            sink.prepare(1, table);
        } catch (IllegalStateException refusal) {
            require("INDEX_CONVERSION_REQUIRES_PLAN".equals(refusal.getMessage()));
            return;
        }
        throw new AssertionError("Global identity unexpectedly passed prepare");
    }

    private static void require(boolean condition) {
        if (!condition) throw new AssertionError("Unexpected native GSI projection");
    }
}
