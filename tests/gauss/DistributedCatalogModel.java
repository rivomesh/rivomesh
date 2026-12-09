package io.github.rivomesh;

import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.GaussTargetProfile;
import io.github.rivomesh.cdc.JdbcSink;
import io.github.rivomesh.cdc.TableRouting;
import io.github.rivomesh.cdc.TableSchema;
import io.github.rivomesh.cdc.TargetProduct;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** Runs the production SELECTs over document-shaped fixture catalogs with native PostgreSQL plans. */
public final class DistributedCatalogModel {
    public static void main(String[] args) throws Exception {
        try (var database = DriverManager.getConnection(args[0], "gauss_model_reader", System.getenv("RIVO_GAUSS_MODEL_PASSWORD"))) {
            if (args.length > 1) {
                var target = target();
                target.syncMode = PipelineConfig.SyncMode.valueOf(args[1]);
                var result = GaussDistributionReview.inspectTarget(model(database), TargetPreflightReviews.target(target),
                        List.of(sourceTable("orders", List.of("tenant_id", "customer_id"))),
                        System.nanoTime() + TimeUnit.SECONDS.toNanos(8), 12 * 1024);
                boolean unavailable = args.length > 2 && "catalog-denied".equals(args[2]);
                require((unavailable ? "CATALOG_UNAVAILABLE" : "CATALOG_OBSERVED").equals(result.state()), result);
                require("NATIVE_RECOVERY_UNQUALIFIED".equals(result.recovery()), result);
                if (!unavailable) require("DISTRIBUTED_RECEIPT_LAYOUT_UNQUALIFIED".equals(result.review().receiptDml()), result);
                try {
                    GaussTargetProfile.requireWritable(model(database), "GAUSSDB");
                    throw new AssertionError("Catalog evidence cleared the distributed write gate");
                } catch (IllegalStateException expected) {
                    require(GaussTargetProfile.DISTRIBUTED_WRITE_UNQUALIFIED.equals(expected.getMessage()), expected);
                }
                System.out.println(Codec.encode(result));
                return;
            }
            database.setReadOnly(true);
            database.setAutoCommit(false);
            String rejected;
            try {
                GaussTargetProfile.requireWritable(database, "GAUSSDB");
                throw new AssertionError("A native PostgreSQL endpoint was promoted to GaussDB");
            } catch (IllegalStateException expected) {
                rejected = expected.getMessage();
                require("GAUSSDB_TARGET_ENGINE_MISMATCH".equals(rejected), rejected);
            }
            try (var query = database.createStatement(); var row = query.executeQuery("SHOW transaction_read_only")) {
                require(row.next() && "on".equals(row.getString(1)), "Database transaction must be read-only");
            }

            var target = target();
            var orders = sourceTable("orders", List.of("tenant_id", "customer_id"));
            orders.indexes.add(index("email_unique", "BTREE", "email"));
            orders.indexes.add(index("business_gsi", "GSI", "email"));
            orders.indexes.add(index("identity_gsi", "GSI", "customer_id", "tenant_id"));
            var reviews = GaussDistributionReview.inspectCatalog(model(database), TargetPreflightReviews.target(target),
                    List.of(orders, sourceTable("pending", List.of("tenant_id")), sourceTable("invalid", List.of("customer_id"))));
            require(!reviews.truncated() && reviews.tables().size() == 3, reviews);
            var review = reviews.tables().getFirst();
            require(review.distributionColumns().equals(List.of("tenant_id")), review);
            require("INCLUDES_HASH_COLUMNS".equals(review.identityCoverage()), review);
            require("DISTRIBUTION_KEY_ASSIGNMENT_REQUIRES_NATIVE_PLAN".equals(review.updateAssessment()), review);
            require(review.proposed().stream().anyMatch(index -> index.action().equals("DOWNGRADE_UNIQUE") && !index.unique()), review);
            require(review.proposed().stream().anyMatch(index -> index.action().equals("REPLACE_GSI") && !index.unique()), review);
            require(review.proposed().stream().anyMatch(index -> index.action().equals("REQUIRES_PLAN")), review);
            require(review.existing().stream().anyMatch(index -> index.kind().equals("GLOBAL_SECONDARY") && index.valid()), review);
            require(review.existing().stream().anyMatch(index -> index.kind().equals("PARTITION_INDEX")), review);
            require(review.existing().stream().anyMatch(index -> index.kind().equals("ORDINARY") && !index.unique()), review);
            require("TABLE_NOT_PRESENT".equals(reviews.tables().get(1).catalogState()), reviews);
            require("DISTRIBUTION_RULE_UNCONFIRMED".equals(reviews.tables().get(2).catalogState()), reviews);

            target.uniquePolicy = JdbcSink.UniquePolicy.PRESERVE;
            var kept = GaussDistributionReview.inspectCatalog(model(database), TargetPreflightReviews.target(target), List.of(orders)).tables().getFirst();
            require(kept.proposed().stream().anyMatch(index -> index.source().equals("email_unique") && index.unique()
                    && index.distributionAssessment().equals("HASH_COLUMNS_MISSING_FROM_KEY")), kept);
            var incompatible = GaussDistributionReview.inspectCatalog(model(database), TargetPreflightReviews.target(target),
                    List.of(sourceTable("orders", List.of("customer_id")))).tables().getFirst();
            require("HASH_COLUMNS_MISSING_FROM_KEY".equals(incompatible.identityCoverage()), incompatible);

            var visited = Map.of("lookupByEmail", plan(database, "email='sample@example.test'"),
                    "lookupByTenant", plan(database, "tenant_id=3"));
            require(visited.get("lookupByEmail").equals(List.of("orders_0", "orders_1"))
                    && visited.get("lookupByTenant").size() == 1, visited);
            var routes = verifyRoutes(model(database), orders);
            database.rollback();
            System.out.println(Codec.encode(Map.of("status", "PASS", "evidence", "HUAWEI_DOCUMENTATION_POSTGRESQL_MODEL",
                    "nativeGaussIdentityRejection", rejected, "writeGate", GaussTargetProfile.DISTRIBUTED_WRITE_UNQUALIFIED,
                    "distributionReview", reviews, "preserveUniqueReview", kept, "missingIdentityCoverage", incompatible.identityCoverage(),
                    "nativePostgresRelationsVisited", visited, "tableRoutingReview", routes)));
        }
    }

    private static Map<String, Object> verifyRoutes(Connection database, TableSchema orders) throws Exception {
        var target = target();
        target.mappings = Map.of("source", "fallback_warehouse");
        target.tableRoutes.add(new TableRouting.Rule("source", "orders_raw", "warehouse", "orders"));
        var routed = sourceTable("orders_raw", List.of("tenant_id", "customer_id"));
        routed.indexes.addAll(orders.indexes);
        var fallback = sourceTable("pending", List.of("tenant_id", "customer_id"));
        var tables = List.of(routed, fallback);
        var mixed = GaussDistributionReview.inspectCatalog(database, TargetPreflightReviews.target(target), tables).tables();
        require(mixed.size() == 2, mixed);
        var renamed = mixed.getFirst();
        require(renamed.schema().equals("warehouse") && renamed.table().equals("orders")
                && renamed.existing().stream().anyMatch(index -> index.kind().equals("GLOBAL_SECONDARY")), renamed);
        var defaulted = mixed.getLast();
        require(defaulted.schema().equals("fallback_warehouse") && defaulted.table().equals("pending")
                && "HASH_COLUMNS_OBSERVED".equals(defaulted.catalogState()), defaulted);
        target.explicitTablesOnly = true;
        require(GaussDistributionReview.inspectCatalog(database, TargetPreflightReviews.target(target), tables).tables().equals(List.of(renamed)), mixed);
        target.explicitTablesOnly = false;
        target.tableRoutes.set(0, new TableRouting.Rule("source", "orders_raw", "fallback_warehouse", "pending"));
        try {
            GaussDistributionReview.inspectCatalog(database, TargetPreflightReviews.target(target), tables);
            throw new AssertionError("Route collision was admitted");
        } catch (IllegalArgumentException collision) {
            require("TABLE_ROUTE_COLLISION".equals(collision.getMessage()), collision);
        }
        return Map.of("explicitCrossSchemaRename", "source.orders_raw -> warehouse.orders",
                "fallbackRoute", "source.pending -> fallback_warehouse.pending", "explicitOnlyExcludesFallback", true,
                "collisionRefused", true);
    }

    private static PipelineConfig.Target target() {
        var target = new PipelineConfig.Target();
        target.id = "gauss-model";
        target.product = TargetProduct.fromName("GAUSSDB");
        target.mappings = Map.of("source", "warehouse");
        target.metadataSchema = "gauss_model";
        return target;
    }

    private static List<String> plan(Connection db, String filter) throws Exception {
        try (var query = db.createStatement(); var row = query.executeQuery("EXPLAIN (FORMAT JSON) SELECT customer_id FROM warehouse.orders WHERE " + filter)) {
            require(row.next(), "Missing native plan");
            return Codec.JSON.readTree(row.getString(1)).findValuesAsText("Relation Name").stream().distinct().sorted().toList();
        }
    }

    private static Connection model(Connection physical) {
        return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                (proxy, operation, args) -> {
                    switch (operation.getName()) {
                        case "prepareStatement" -> {
                            String sql = (String) args[0];
                            require(sql.stripLeading().startsWith("SELECT "), sql);
                            args[0] = sql.replace("pg_catalog.pgxc_class", "gauss_model.pgxc_class")
                                    .replace("pg_catalog.pg_class ", "gauss_model.pg_class ")
                                    .replace("pg_catalog.pg_rlspolicy", "gauss_model.pg_rlspolicy");
                        }
                        case "createStatement" -> { return modelIdentity(physical.createStatement()); }
                        case "setReadOnly" -> require(Boolean.TRUE.equals(args[0]), operation);
                        case "setAutoCommit" -> require(Boolean.FALSE.equals(args[0]), operation);
                        case "rollback" -> {}
                        default -> throw new AssertionError(operation);
                    }
                    return invoke(physical, operation, args);
                });
    }

    private static Statement modelIdentity(Statement statement) {
        return (Statement) Proxy.newProxyInstance(Statement.class.getClassLoader(), new Class<?>[]{Statement.class},
                (proxy, operation, args) -> {
                    if (operation.getName().equals("executeQuery")) {
                        String sql = (String) args[0];
                        if (sql.equals("SELECT pg_catalog.version()")) args[0] = "SELECT 'gaussdb (GaussDB Kernel documented model)'";
                        else if (sql.contains("FROM pg_catalog.pgxc_node")) {
                            args[0] = sql.replace("pg_catalog.pgxc_node", "gauss_model.pgxc_node")
                                    .replace("pg_catalog.current_setting('pgxc_node_name')", "'model_cn1'");
                        } else throw new AssertionError(sql);
                    }
                    return invoke(statement, operation, args);
                });
    }

    private static Object invoke(Object receiver, java.lang.reflect.Method method, Object[] args) throws Throwable {
        try { return method.invoke(receiver, args); }
        catch (InvocationTargetException failure) { throw failure.getCause(); }
    }

    private static TableSchema sourceTable(String name, List<String> key) {
        var table = new TableSchema();
        table.database = "source";
        table.name = name;
        table.id = TableSchema.identity("source", "", name);
        table.primaryKey.addAll(key);
        for (String field : List.of("tenant_id", "customer_id", "email")) {
            var column = new TableSchema.Column();
            column.name = field;
            table.columns.add(column);
        }
        return table;
    }

    private static TableSchema.Index index(String name, String method, String... columns) {
        var index = new TableSchema.Index();
        index.name = name;
        index.method = method;
        index.unique = true;
        index.columns.addAll(List.of(columns));
        return index;
    }

    private static void require(boolean condition, Object evidence) {
        if (!condition) throw new AssertionError(evidence);
    }
}
