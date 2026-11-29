package io.github.rivomesh.platform;

import java.util.UUID;

/** Verifies native metadata for a disposable SQL Server catalog with a separate read identity. */
public final class SqlServerCatalogNative {
    public static void main(String[] args) {
        String revision = UUID.randomUUID().toString();
        var role = ConnectionRegistry.Role.SOURCE;
        var connection = new ConnectionRegistry.Definition("sqlserver-catalog", revision, "Catalog test", "SQLSERVER",
                args[0], args[2], System.getenv("RM_CATALOG_SQLSERVER_PASSWORD"), "", "", null).forRole(role);
        try (var explorer = new ConnectionExplorer()) {
            var relation = detail(explorer, connection, args[1], "catalog_orders", ConnectionCatalog.Format.POSTGRESQL);
            var columns = relation.columns();
            require("Catalog table comment".equals(relation.comment()));
            require(columns.stream().anyMatch(column -> column.name().equals("order_id") && !column.nullable()
                    && "bigint".equals(column.projection().type())));
            require(columns.stream().anyMatch(column -> column.name().equals("label")
                    && "nvarchar(26)".equals(column.nativeType()) && "Catalog column comment".equals(column.comment())
                    && column.defaultExpression().contains("pending") && "text".equals(column.projection().type())));
            require(columns.stream().anyMatch(column -> column.name().equals("calculated")
                    && column.generatedExpression().contains("order_id") && "PERSISTED".equals(column.attributes())));
            var constraints = relation.constraintsAndIndexes();
            require(constraints.get("primaryKeys").toString().contains("order_id"));
            require(constraints.get("foreignKeys").toString().contains("catalog_people"));
            require(constraints.get("indexes").toString().contains("catalog_label_index"));
            require(constraints.get("constraints").toString().contains("catalog_nonnegative"));
            var view = detail(explorer, connection, args[1], "catalog_summary", ConnectionCatalog.Format.NATIVE);
            require(view.viewDefinition().contains("catalog_orders"));
            try {
                detail(explorer, connection, args[1], "catalog_private", ConnectionCatalog.Format.NATIVE);
                throw new AssertionError("Unexpected visibility of unrestricted fixture table");
            } catch (IllegalArgumentException expected) {
                require("CONNECTION_EXPLORER_TABLE_NOT_VISIBLE".equals(expected.getMessage()));
            }
        }
        System.out.println("PASS Native SQL Server details, PostgreSQL projection and private relation refusal");
    }

    private static ConnectionCatalog.Relation detail(ConnectionExplorer explorer, ConnectionRegistry.Definition login,
                                                     String catalog, String table, ConnectionCatalog.Format format) {
        return explorer.catalog(login, "local", new ConnectionExplorer.BrowseSelection(catalog, "catalog_fixture",
                table, null, 1, format)).relation();
    }

    private static void require(boolean condition) {
        if (!condition) throw new AssertionError("Unexpected catalog response");
    }
}
