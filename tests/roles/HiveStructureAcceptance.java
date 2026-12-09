import io.github.rivomesh.DatabaseStructure;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.cdc.HiveSqlClient;
import io.github.rivomesh.cdc.TargetProduct;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** Catalog reads against a disposable HiveServer2. */
public final class HiveStructureAcceptance {
    public static void main(String[] args) throws Exception {
        String namespace = "catalog_" + UUID.randomUUID().toString().replace("-", "");
        var config = new PipelineConfig();
        config.databases.add("sales");
        var sink = new PipelineConfig.Target();
        sink.id = "hive";
        sink.setProductId("HIVE");
        sink.url = args[0];
        sink.username = "hive";
        sink.setLegacyAnalyticalGroup("hive", io.github.rivomesh.cdc.Codec.JSON.createObjectNode());
        sink.mappings.put("sales", namespace);
        config.targets.add(sink);

        try (var fixture = new HiveSqlClient(sink.url, sink.username, null, 60, 8192, 32768)) {
            fixture.execute("CREATE DATABASE " + namespace);
            try {
                run(fixture, config, namespace);
            } finally {
                fixture.execute("DROP DATABASE " + namespace + " CASCADE");
            }
        }
        System.out.println("HIVE_STRUCTURE_ACCEPTANCE_OK");
    }

    private static void run(HiveSqlClient fixture, PipelineConfig config, String namespace) throws Exception {
        String orders = namespace + ".orders";
        fixture.execute("CREATE TABLE " + orders + " (id BIGINT, amount DECIMAL(18, 2))"
                + " PARTITIONED BY (sales_day DATE) STORED AS ORC");
        List<String> names = new ArrayList<>(List.of("orders"));
        for (int index = 0; index < 20; index++) {
            String name = "orders_" + String.format(java.util.Locale.ROOT, "%02d", index);
            fixture.execute("CREATE VIEW " + namespace + "." + name + " AS SELECT id FROM " + orders);
            names.add(name);
        }

        Map<String, Object> first = DatabaseStructure.read(config, selection(namespace, null, null));
        require(names.subList(0, 20).equals(first.get("tables")), "first page");
        require(names.get(19).equals(first.get("next")), "first cursor");
        Map<String, Object> last = DatabaseStructure.read(config, selection(namespace, null, (String) first.get("next")));
        require(names.subList(20, 21).equals(last.get("tables")) && !last.containsKey("next"), "last page");
        require(last.containsKey("observedAt"), "observation timestamp");

        Map<?, ?> table = (Map<?, ?>) DatabaseStructure.read(config, selection(namespace, "orders", null)).get("table");
        require(List.of("id", "amount", "sales_day").equals(columns(table)), "table and partition column order");
        require(List.of("primaryKeys", "foreignKeys", "constraints", "indexes").equals(table.get("unavailable")),
                "metadata coverage");
        Map<?, ?> view = (Map<?, ?>) DatabaseStructure.read(config, selection(namespace, "orders_19", null)).get("table");
        require(List.of("id").equals(columns(view)), "view columns");
        fixture.execute("ALTER TABLE " + orders + " ADD COLUMNS (country STRING)");
        Map<?, ?> refreshed = (Map<?, ?>) DatabaseStructure.read(config, selection(namespace, "orders", null)).get("table");
        require(List.of("id", "amount", "country", "sales_day").equals(columns(refreshed)), "refresh reads native DDL");
        try {
            DatabaseStructure.read(config, selection("default", null, null));
            throw new AssertionError("unmapped namespace admitted");
        } catch (IllegalArgumentException expected) {
            require("STRUCTURE_NAMESPACE_NOT_CONFIGURED".equals(expected.getMessage()), "namespace visibility");
        }
    }

    private static DatabaseStructure.Selection selection(String namespace, String table, String after) {
        return new DatabaseStructure.Selection("hive", namespace, table, after);
    }

    private static List<?> columns(Map<?, ?> table) {
        return ((List<?>) table.get("columns")).stream().map(column -> ((Map<?, ?>) column).get("name")).toList();
    }

    private static void require(boolean condition, String text) {
        if (!condition) throw new AssertionError(text);
    }
}
