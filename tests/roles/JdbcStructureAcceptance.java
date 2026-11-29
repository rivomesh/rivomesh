import io.github.rivomesh.DatabaseStructure;
import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.cdc.TargetProduct;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

/** Exercises native metadata with an isolated database or schema. */
public final class JdbcStructureAcceptance {
    public static void main(String[] args) throws Exception {
        var product = TargetProduct.valueOf(args[0]);
        String driver = switch (product) {
            case KINGBASE -> "com.kingbase8.Driver";
            case DM -> "dm.jdbc.driver.DmDriver";
            case OCEANBASE -> "com.mysql.cj.jdbc.Driver";
            case GBASE_8C -> "com.gbase8c.Driver";
            default -> throw new IllegalArgumentException("Unsupported test product");
        };
        String suffix = UUID.randomUUID().toString().replace("-", "").substring(0, 16);
        String namespace = nativeName(product, "catalog_" + suffix);
        String table = nativeName(product, "orders");
        String view = nativeName(product, "recent_orders");
        String qualified = namespace + "." + table;
        var config = new PipelineConfig();
        config.databases.add("sales");
        var sink = new PipelineConfig.Target();
        sink.id = "native";
        sink.product = product;
        sink.url = args[1];
        sink.username = args[2];
        sink.password = System.getenv("RIVOMESH_TEST_DB_PASSWORD");
        sink.mappings.put("sales", namespace);
        config.targets.add(sink);

        String namespaceType = product.mysqlDialect() ? "DATABASE" : "SCHEMA";
        try (var connection = JdbcConnections.open(driver, sink.url, sink.username, sink.password);
             var sql = connection.createStatement()) {
            sql.execute("CREATE " + namespaceType + " " + namespace);
            try {
                sql.execute("CREATE TABLE " + namespace + ".customers (id INTEGER PRIMARY KEY)");
                sql.execute("CREATE TABLE " + qualified + " (id INTEGER PRIMARY KEY, customer_id INTEGER NOT NULL,"
                        + " amount DECIMAL(18,2), CONSTRAINT ck_amount CHECK (amount >= 0),"
                        + " CONSTRAINT fk_customer FOREIGN KEY (customer_id) REFERENCES " + namespace + ".customers(id))");
                sql.execute("CREATE INDEX order_amount ON " + qualified + " (amount)");
                sql.execute("CREATE VIEW " + namespace + "." + view + " AS SELECT id FROM " + qualified);
                var names = new ArrayList<>(List.of(nativeName(product, "customers"), table));
                for (int i = 0; i < 19; i++) {
                    String name = nativeName(product, "orders_" + String.format(Locale.ROOT, "%02d", i));
                    sql.execute("CREATE VIEW " + namespace + "." + name + " AS SELECT id FROM " + qualified);
                    names.add(name);
                }
                names.add(view);
                var first = DatabaseStructure.read(config, selection(namespace, null, null));
                require(names.subList(0, 20).equals(first.get("tables")), "first page", first.get("tables"));
                require(names.get(19).equals(first.get("next")), "cursor", first.get("next"));
                var last = DatabaseStructure.read(config, selection(namespace, null, (String) first.get("next")));
                require(names.subList(20, names.size()).equals(last.get("tables")) && !last.containsKey("next"),
                        "last page", last.get("tables"));
                Map<?, ?> detail = (Map<?, ?>) DatabaseStructure.read(config, selection(namespace, table, null)).get("table");
                checkField(detail, "columns", "name", nativeName(product, "id"));
                checkField(detail, "primaryKeys", "column", nativeName(product, "id"));
                checkField(detail, "foreignKeys", "column", nativeName(product, "customer_id"));
                checkField(detail, "constraints", "name", nativeName(product, "ck_amount"));
                checkField(detail, "indexes", "name", nativeName(product, "order_amount"));
                Map<?, ?> viewDetail = (Map<?, ?>) DatabaseStructure.read(config, selection(namespace, view, null)).get("table");
                require("VIEW".equals(viewDetail.get("type")), "view type", viewDetail.get("type"));
            } finally {
                sql.execute("DROP " + namespaceType + " " + namespace + (product.mysqlDialect() ? "" : " CASCADE"));
            }
            System.out.println(product + "_STRUCTURE_ACCEPTANCE_OK " + connection.getMetaData().getDatabaseProductVersion());
        }
    }

    private static String nativeName(TargetProduct product, String name) {
        return product == TargetProduct.DM ? name.toUpperCase(Locale.ROOT) : name;
    }

    private static DatabaseStructure.Selection selection(String namespace, String table, String after) {
        return new DatabaseStructure.Selection("native", namespace, table, after);
    }

    private static void checkField(Map<?, ?> table, String group, String field, String expected) {
        List<?> records = (List<?>) table.get(group);
        require(records.stream().map(row -> ((Map<?, ?>) row).get(field)).anyMatch(expected::equals), group, records);
    }

    private static void require(boolean condition, String text, Object actual) {
        if (!condition) throw new AssertionError(text + " returned " + actual);
    }
}
