package io.github.rivomesh;

import io.github.rivomesh.cdc.AnalyticalStructure;
import io.github.rivomesh.cdc.Codec;

import java.util.LinkedHashMap;
import java.util.List;

/** Compare native catalog reads and durable source identity across packaged runtimes. */
public final class AnalyticalSourceIdentity {
    public static void main(String[] args) throws Exception {
        String product = args[0], endpoint = args[1], user = args[2], namespace = args[3], table = args[4];
        String password = System.getenv("RM_CATALOG_FIXTURE_PASSWORD");
        var config = new PipelineConfig();
        config.pipelineId = "analytical-source-fixture";
        config.source.type = product;
        config.source.clusterId = config.pipelineId;
        config.source.topology = "SINGLE";
        config.source.username = user;
        config.source.password = password;
        config.source.jdbc = new Config.JdbcSource();
        config.source.jdbc.url = endpoint;
        config.databases = List.of(namespace);
        config.sourceTables.put(namespace, List.of(table));
        var target = new PipelineConfig.Target();
        target.id = "target";
        target.setProductId("POSTGRESQL");
        target.url = "jdbc:postgresql://127.0.0.1:1/fixture";
        target.username = "fixture";
        target.syncMode = PipelineConfig.SyncMode.SNAPSHOT_ONLY;
        target.mappings.put(namespace, "snapshot_output");
        config.targets.add(target);
        config.validate();

        var result = new LinkedHashMap<String, Object>();
        result.put("fingerprint", config.fingerprint());
        try (var source = PipelineSources.open(config, "original-generation")) {
            var position = source.position();
            source.validateFailover(position, List.of(position));
            result.put("position", position);
            var tables = source.discover();
            if (tables.size() != 1 || !table.equals(tables.getFirst().name)) throw new AssertionError("source scope changed");
            result.put("tables", tables);
            try (var snapshot = source.snapshot(tables.getFirst())) {
                if (!position.equals(snapshot.baseline())) throw new AssertionError("snapshot cut changed");
                var rows = snapshot.next(2);
                if (rows.size() != 1 || !snapshot.next(2).isEmpty()) throw new AssertionError("fixture row missing");
                result.put("rows", rows);
            }
        }

        var targetDocument = Codec.JSON.createObjectNode().put("id", "native").put("product", product)
                .put("url", endpoint).put("username", user).put("password", password);
        if ("DORIS".equals(product)) targetDocument.putObject("doris");
        var analytical = Codec.JSON.treeToValue(targetDocument, PipelineConfig.Target.class);
        result.put("targetTables", AnalyticalStructure.tables(analytical, namespace, null, 256));
        result.put("targetStructure", AnalyticalStructure.describe(analytical, namespace, table));
        System.out.println(Codec.encode(result));
    }
}
