package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.GaussTargetProfile;
import io.github.rivomesh.cdc.TargetProduct;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

/** Applies only document-shaped PGXC catalog substitutions to a real PostgreSQL login. */
public final class DistributedSavedCatalogModel {
    private static final String COORDINATOR = "model_cn1";
    private static final String ENDPOINT = "model-endpoint";
    private static final String REVISION = "model-revision";

    public static void main(String[] args) throws Exception {
        String username = "gauss_model_reader";
        String secret = System.getenv("RIVO_GAUSS_MODEL_PASSWORD");
        String address = args[0];
        var role = ConnectionRegistry.Role.SINK;
        var saved = new ConnectionRegistry.Definition(ENDPOINT, REVISION, "Catalog fixture", "GAUSSDB",
                address, username, secret, "2026-01-01T00:00:00Z", "2026-01-01T00:00:00Z", null);
        var definition = saved.forRole(role);
        try (var explorer = explorer(COORDINATOR)) {
            if (args.length > 1 && "catalog-denied".equals(args[1])) {
                var relation = relation(explorer, definition, "orders", ConnectionCatalog.Format.NATIVE);
                require(distribution(relation).path("state").asText().equals("CATALOG_UNAVAILABLE"), relation);
                require(!distribution(relation).hasNonNull("locator") && distribution(relation).path("columns").isEmpty(), relation);
                require(!relation.path("columns").isEmpty(), relation);
                require(indexKinds(relation).contains("GLOBAL_SECONDARY"), relation);
                System.out.println(Codec.encode(Map.of("distribution", "CATALOG_UNAVAILABLE", "columnsRetained", true)));
                return;
            }
            var database = explorer.catalog(definition, "a", new ConnectionExplorer.BrowseSelection(null, null, null, null, 3), role);
            require(database.revision().equals(REVISION) && database.nodeId().equals("a"), database);
            require(database.kind() == ConnectionExplorer.Kind.CATALOG && database.items().size() == 1
                    && database.items().getFirst().name().equals("postgres"), database);
            var namespace = explorer.catalog(definition, "a",
                    new ConnectionExplorer.BrowseSelection("postgres", null, null, null, 50), role);
            require(namespace.items().stream().anyMatch(item -> item.name().equals("warehouse")), namespace);
            require(namespace.items().stream().noneMatch(item -> item.name().equals("hidden_catalog_schema")), namespace);
            var first = explorer.catalog(definition, "a",
                    new ConnectionExplorer.BrowseSelection("postgres", "warehouse", null, null, 1), role);
            require(first.items().size() == 1 && first.items().getFirst().name().equals("catalog_partial")
                    && first.next() != null, first);
            var follow = explorer.catalog(definition, "a",
                    new ConnectionExplorer.BrowseSelection("postgres", "warehouse", null, first.next(), 50), role);
            require(follow.items().stream().anyMatch(item -> item.name().equals("orders"))
                    && follow.items().stream().noneMatch(item -> item.name().equals("secret_relation")), follow);
            var columns = explorer.catalog(definition, "a",
                    new ConnectionExplorer.BrowseSelection("postgres", "warehouse", "catalog_partial", null, 5), role);
            require(columns.items().stream().map(ConnectionExplorer.Item::name).toList().equals(List.of("visible_value")), columns);
            denied("CONNECTION_EXPLORER_SCOPE_NOT_VISIBLE", () -> explorer.catalog(definition, "a",
                    new ConnectionExplorer.BrowseSelection("different_database", "warehouse", "orders", null, 1,
                            ConnectionCatalog.Format.NATIVE), role));
            denied("CONNECTION_EXPLORER_TABLE_NOT_VISIBLE", () -> relation(explorer, definition, "secret_relation",
                    ConnectionCatalog.Format.NATIVE));
            denied("CONNECTION_EXPLORER_PREVIEW_UNAVAILABLE", () -> explorer.preview(definition, "a", "postgres",
                    "warehouse", "orders", 1));

            var nativeRelation = relation(explorer, definition, "orders", ConnectionCatalog.Format.NATIVE);
            var nativeDistribution = distribution(nativeRelation);
            require(nativeDistribution.path("state").asText().equals("OBSERVED")
                    && nativeDistribution.path("locator").asText().equals("H"), nativeRelation);
            require(textItems(nativeDistribution.path("columns")).equals(List.of("tenant_id")), nativeRelation);
            require(nativeRelation.path("comment").asText().equals("Distributed inventory model"), nativeRelation);
            var nativeColumn = nativeRelation.path("columns").get(0);
            require(nativeColumn.path("nativeType").asText().equals("integer") && !nativeColumn.hasNonNull("projection"), nativeColumn);
            require(nativeRelation.path("constraintsAndIndexes").path("primaryKeys").get(0).path("column").asText()
                    .equals("tenant_id"), nativeRelation);
            var kinds = indexKinds(nativeRelation);
            require(kinds.containsAll(List.of("ORDINARY", "GLOBAL_SECONDARY", "PARTITION_INDEX")), nativeRelation);
            var indexes = nativeRelation.path("constraintsAndIndexes").path("indexes");
            require(hasNonUniqueIndex(indexes, "model_gsi", "GLOBAL_SECONDARY"), indexes);
            require(hasNonUniqueIndex(indexes, "model_ordinary", "ORDINARY"), indexes);

            var projected = relation(explorer, definition, "orders", ConnectionCatalog.Format.POSTGRESQL);
            var projection = projected.path("columns").get(0).path("projection");
            require(projection.path("type").asText().equals("integer") && projection.path("status").asText().equals("MAPPED"), projected);
            require(projected.path("columns").get(2).path("projection").path("status").asText().equals("REVIEW_REQUIRED"), projected);
            require(distribution(projected).equals(nativeDistribution), projected);

            var partial = relation(explorer, definition, "catalog_partial", ConnectionCatalog.Format.POSTGRESQL);
            require(partial.path("columns").size() == 1 && partial.path("columns").get(0).path("name").asText()
                    .equals("visible_value"), partial);
            require(!partial.hasNonNull("comment") && distribution(partial).isMissingNode()
                    && partial.path("constraintsAndIndexes").path("indexes").isEmpty()
                    && textItems(partial.path("unavailable")).containsAll(List.of("distribution", "indexes")), partial);
            require(!partial.toString().contains("secret_distribution") && !partial.toString().contains("secret_index"), partial);

            var invalid = relation(explorer, definition, "invalid", ConnectionCatalog.Format.NATIVE);
            require(distribution(invalid).path("state").asText().equals("DISTRIBUTION_RULE_UNCONFIRMED")
                    && distribution(invalid).path("columns").isEmpty(), invalid);
            var multiple = distribution(relation(explorer, definition, "model_multiple", ConnectionCatalog.Format.NATIVE));
            require(multiple.path("state").asText().equals("OBSERVED") && textItems(multiple.path("columns"))
                    .equals(List.of("second_key", "first_key")), multiple);
            var replicated = distribution(relation(explorer, definition, "model_replicated", ConnectionCatalog.Format.NATIVE));
            require(replicated.path("state").asText().equals("OBSERVED") && replicated.path("locator").asText().equals("R")
                    && replicated.path("columns").isEmpty(), replicated);
            var view = relation(explorer, definition, "catalog_view", ConnectionCatalog.Format.NATIVE);
            require(view.path("type").asText().equals("VIEW") && !view.hasNonNull("viewDefinition")
                    && textItems(view.path("unavailable")).contains("viewDefinition"), view);

            try (var plain = explorer(null); var unknownNode = explorer("model_unknown"); var dataNode = explorer("model_dn1")) {
                denied("CONNECTION_EXPLORER_PROFILE_MISMATCH", () -> relation(plain, definition, "orders", ConnectionCatalog.Format.NATIVE));
                denied("CONNECTION_EXPLORER_PROFILE_MISMATCH", () -> relation(unknownNode, definition, "orders", ConnectionCatalog.Format.NATIVE));
                var dataNodeRelation = relation(dataNode, definition, "orders", ConnectionCatalog.Format.NATIVE);
                require(distribution(dataNodeRelation).path("state").asText().equals("OBSERVED"), dataNodeRelation);
                require(indexKinds(dataNodeRelation).contains("GLOBAL_SECONDARY"), dataNodeRelation);
            }
            try (var dataNode = model(DriverManager.getConnection(address, username, secret), "model_dn1")) {
                try {
                    GaussTargetProfile.check(dataNode, TargetProduct.GAUSSDB);
                    throw new AssertionError("A direct DN is ineligible for the GaussDB target profile");
                } catch (IllegalStateException refusal) {
                    require(GaussTargetProfile.COORDINATOR_REQUIRED.equals(refusal.getMessage()), refusal);
                }
            }
            System.out.println(Codec.encode(Map.of("status", "PASS", "evidence", "HUAWEI_DOCUMENTATION_POSTGRESQL_MODEL",
                    "indexKinds", kinds, "distribution", nativeDistribution, "readOnlyTransaction", true,
                    "visibilityCases", List.of("partial-column", "private-view-definition", "invisible-table", "invisible-schema",
                            "other-database", "row-preview-unavailable", "native-postgresql-rejected", "unknown-node-rejected",
                            "data-node-structure", "data-node-target-rejected"),
                    "postgresqlProjection", projection, "invalidDistributionRuleDetected", true,
                    "orderedDistributionKeys", textItems(multiple.path("columns")), "replicatedPlacement", replicated)));
        }
    }

    private static ConnectionExplorer explorer(String localNode) {
        return new ConnectionExplorer(definition -> {
            var db = DriverManager.getConnection(definition.endpoint(), definition.username(), definition.credential());
            return localNode == null ? db : model(db, localNode);
        });
    }

    private static JsonNode relation(ConnectionExplorer explorer, ConnectionRegistry.Definition definition, String table,
                                     ConnectionCatalog.Format format) {
        var page = explorer.catalog(definition, "a",
                new ConnectionExplorer.BrowseSelection("postgres", "warehouse", table, null, 1, format),
                ConnectionRegistry.Role.SINK);
        require(page.revision().equals(REVISION) && page.nodeId().equals("a") && page.items().isEmpty(), page);
        var data = Codec.JSON.valueToTree(page);
        require(!data.toString().contains(definition.credential()) && !data.toString().contains(definition.endpoint()), data);
        return data.path("relation");
    }

    private static JsonNode distribution(JsonNode relation) {
        return relation.path("nativeAttributes").path("distribution");
    }

    private static TreeSet<String> indexKinds(JsonNode relation) {
        var kinds = new TreeSet<String>();
        relation.path("constraintsAndIndexes").path("indexes").forEach(item -> kinds.add(item.path("kind").asText()));
        return kinds;
    }

    private static boolean hasNonUniqueIndex(JsonNode indexes, String name, String kind) {
        for (var index : indexes) {
            if (name.equals(index.path("name").asText()) && kind.equals(index.path("kind").asText())
                    && !index.path("unique").asBoolean()) return true;
        }
        return false;
    }

    private static List<String> textItems(JsonNode values) {
        var names = new ArrayList<String>();
        values.forEach(value -> names.add(value.asText()));
        return names;
    }

    private static Connection model(Connection physical, String localNode) {
        return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                (proxy, operation, parameters) -> {
                    if (operation.getName().equals("createStatement")) return identity(physical.createStatement(), localNode);
                    if (operation.getName().equals("prepareStatement")) {
                        String sql = ((String) parameters[0]).stripLeading();
                        require(sql.startsWith("SELECT ") || sql.startsWith("WITH ") || sql.equals("SET TRANSACTION READ ONLY"), sql);
                        if (!sql.equals("SET TRANSACTION READ ONLY") && !physical.getAutoCommit()) requireReadOnly(physical);
                        parameters[0] = sql.replace("pg_catalog.pgxc_class", "gauss_model.pgxc_class")
                                .replace("pg_catalog.pg_class ", "gauss_model.pg_class ");
                    }
                    return invoke(physical, operation, parameters);
                });
    }

    private static Statement identity(Statement physical, String localNode) {
        return (Statement) Proxy.newProxyInstance(Statement.class.getClassLoader(), new Class<?>[]{Statement.class},
                (proxy, operation, parameters) -> {
                    if (operation.getName().equals("executeQuery")) {
                        String sql = (String) parameters[0];
                        require(sql.stripLeading().startsWith("SELECT "), sql);
                        if (sql.equals("SELECT pg_catalog.version()")) parameters[0] = "SELECT 'gaussdb (GaussDB Kernel documented model)'";
                        if (sql.contains("FROM pg_catalog.pgxc_node"))
                            parameters[0] = sql.replace("pg_catalog.pgxc_node", "gauss_model.pgxc_node")
                                    .replace("pg_catalog.current_setting('pgxc_node_name')", "'" + localNode + "'");
                    }
                    return invoke(physical, operation, parameters);
                });
    }

    private static void requireReadOnly(Connection database) throws SQLException {
        try (var query = database.createStatement(); var value = query.executeQuery("SHOW transaction_read_only")) {
            require(value.next() && "on".equals(value.getString(1)), "Native PostgreSQL transaction must be read-only");
        }
    }

    private static Object invoke(Object receiver, Method operation, Object[] parameters) throws Throwable {
        try { return operation.invoke(receiver, parameters); }
        catch (InvocationTargetException failure) { throw failure.getCause(); }
    }

    private static void denied(String expected, Runnable attempt) {
        try {
            attempt.run();
            throw new AssertionError("Expected failure: " + expected);
        } catch (IllegalArgumentException | TaskService.Conflict failure) {
            require(expected.equals(failure.getMessage()), failure);
        }
    }

    private static void require(boolean condition, Object detail) {
        if (!condition) throw new AssertionError(detail);
    }
}
