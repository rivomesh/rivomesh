import io.github.rivomesh.DatabaseStructure;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.cdc.TargetProduct;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

/** Read the isolated logged database provisioned by structure.sql. */
public final class StructureAcceptance {
    public static void main(String[] args) throws Exception {
        var config = new PipelineConfig();
        config.databases.add("sales");
        var target = new PipelineConfig.Target();
        target.product = TargetProduct.GBASE_8S;
        target.id = "gbase8s";
        target.url = args[0];
        String database = args[1];
        target.username = args[2];
        target.password = System.getenv("RIVOMESH_TEST_DB_PASSWORD");
        target.mappings.put("sales", database);
        config.targets.add(target);

        var names = new TreeSet<String>();
        String cursor = null;
        for (int page = 0; page < 10; page++) {
            var response = DatabaseStructure.read(config, selection(database, null, cursor));
            require(database.equals(response.get("catalog")) && response.get("schema") == null, "database scope");
            @SuppressWarnings("unchecked")
            var chunk = (List<String>) response.get("tables");
            require(chunk.size() <= 20 && chunk.stream().distinct().sorted().toList().equals(chunk), "sorted bounded page");
            for (String name : chunk) require(names.add(name), "duplicate " + name);
            cursor = (String) response.get("next");
            if (cursor == null) break;
        }
        require(cursor == null && names.containsAll(List.of("orders", "customers", "recent_orders")), "complete traversal");
        require(!names.contains("rm3_sink_job") && !names.contains("rm_sink_job"), "internal receipt visible");
        var order = (Map<?, ?>) DatabaseStructure.read(config, selection(database, "orders", null)).get("table");
        requireField(order, "columns", "name", "amount");
        requireField(order, "primaryKeys", "column", "id");
        requireField(order, "foreignKeys", "column", "customer_id");
        requireField(order, "constraints", "name", "ck_amount");
        requireField(order, "indexes", "name", "order_amount");
        var view = (Map<?, ?>) DatabaseStructure.read(config, selection(database, "recent_orders", null)).get("table");
        require("VIEW".equals(view.get("type")), "view type");
        requireField(view, "columns", "name", "id");
        target.mappings.put("sales", "another_database");
        try {
            DatabaseStructure.read(config, selection("another_database", null, null));
            throw new AssertionError("wrong SQLI database admitted");
        } catch (IllegalArgumentException expected) {
            require("STRUCTURE_NAMESPACE_NOT_VISIBLE".equals(expected.getMessage()), "wrong database error");
        }
        System.out.println("GBASE8S_STRUCTURE_ACCEPTANCE_OK");
    }

    private static DatabaseStructure.Selection selection(String database, String table, String next) {
        return new DatabaseStructure.Selection("gbase8s", database, table, next);
    }

    private static void requireField(Map<?, ?> detail, String group, String field, String expected) {
        var records = (List<?>) detail.get(group);
        require(records.stream().map(record -> ((Map<?, ?>) record).get(field)).anyMatch(expected::equals), group);
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }
}
