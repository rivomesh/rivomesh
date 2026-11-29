package io.github.rivomesh.platform;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/** Verifies saved-role exploration against a disposable Oracle CDB root and PDB. */
public final class OracleExplorerNative {
    private static final String REVISION = UUID.randomUUID().toString();
    private static final String NODE = "oracle-native-fixture";
    private static final String PDB = "FREEPDB1";
    private static final String ROOT = "CDB$ROOT";
    private static final String PDB_OWNER = "RM_EXP_OWNER";
    private static final String ROOT_OWNER = "C##RM_EXP_ROOT_OWNER";
    private static final String PDB_READER = "RM_EXP_READER";
    private static final String ROOT_READER = "C##RM_EXP_ROOT_READER";

    private OracleExplorerNative() {}

    public static void main(String[] args) {
        require(args.length == 2, "Expected separate Oracle PDB and CDB-root JDBC URLs");
        String password = System.getenv("ORACLE_EXPLORER_PASSWORD");
        require(password != null && !password.isBlank(), "Expected disposable Oracle fixture password");
        var pdb = connection("pdb", args[0], PDB_READER, password);
        var root = connection("root", args[1], ROOT_READER, password);
        try (var explorer = new ConnectionExplorer()) {
            verifyScope(explorer, pdb, PDB, ROOT);
            verifyScope(explorer, root, ROOT, PDB);
            require(schemas(explorer, pdb, PDB).contains(PDB_OWNER), "Granted PDB schema missing");
            require(schemas(explorer, root, ROOT).contains(ROOT_OWNER), "Granted root schema missing");

            var table = explorer.browse(pdb, NODE, PDB, PDB_OWNER, null, null, 1);
            require(table.kind() == ConnectionExplorer.Kind.TABLE && names(table).equals(List.of("Odd Sales"))
                    && "Odd Sales".equals(table.next()), "Unexpected PDB first table page");
            var next = explorer.browse(pdb, NODE, PDB, PDB_OWNER, null, table.next(), 1);
            require(names(next).equals(List.of("Sales View")) && "Sales View".equals(next.next()), "Unexpected PDB second table page");
            var columns = explorer.browse(pdb, NODE, PDB, PDB_OWNER, "Odd Sales", null, 2);
            require(columns.kind() == ConnectionExplorer.Kind.COLUMN
                    && names(columns).equals(List.of("Order Id", "Text Value")) && "2".equals(columns.next()),
                    "Unexpected PDB first column page");
            require(names(explorer.browse(pdb, NODE, PDB, PDB_OWNER, "Odd Sales", columns.next(), 2))
                    .equals(List.of("Payload")), "Unexpected PDB second column page");
            var relation = explorer.catalog(pdb, NODE, new ConnectionExplorer.BrowseSelection(
                    PDB, PDB_OWNER, "Odd Sales", null, 1, ConnectionCatalog.Format.POSTGRESQL)).relation();
            require(relation.comment().equals("PDB sales inventory")
                    && relation.columns().getFirst().nativeType().equals("NUMBER")
                    && relation.columns().getFirst().projection().type().equals("numeric")
                    && relation.columns().get(1).comment().equals("Original display label"),
                    "Expected Oracle native comment and PostgreSQL projection");
            require(relation.constraintsAndIndexes().get("indexes").toString().contains("SALES_LABEL_INDEX"),
                    "Expected Oracle native index");
            var generated = explorer.catalog(pdb, NODE, new ConnectionExplorer.BrowseSelection(
                    PDB, PDB_OWNER, "Scan B", null, 1, ConnectionCatalog.Format.POSTGRESQL)).relation();
            require(generated.columns().get(1).defaultExpression().contains("2024-01-01")
                    && generated.columns().get(1).projection().type().equals("timestamp(0)")
                    && generated.columns().get(2).generatedExpression().contains("ID")
                    && generated.constraintsAndIndexes().get("foreignKeys").toString().contains("Odd Sales")
                    && generated.constraintsAndIndexes().get("constraints").toString().contains("SCAN_POSITIVE"),
                    "Expected Oracle default, generated column, projected DATE, foreign key and CHECK");
            var view = explorer.catalog(pdb, NODE, new ConnectionExplorer.BrowseSelection(
                    PDB, PDB_OWNER, "Sales View", null, 1, ConnectionCatalog.Format.NATIVE)).relation();
            require(view.viewDefinition().contains("Odd Sales"), "Expected native Oracle view text");
            var preview = explorer.preview(pdb, NODE, PDB, PDB_OWNER, "Odd Sales", 2);
            require(REVISION.equals(preview.revision()) && NODE.equals(preview.nodeId()), "Unexpected PDB preview identity");
            require(preview.columns().equals(List.of("Order Id", "Text Value", "Payload"))
                    && preview.rows().size() == 2 && preview.truncated(), "PDB preview did not honor its row bound");
            for (var row : preview.rows()) {
                require(row.get(0).matches("[1-3]") && row.get(1).length() == 256
                        && "[value omitted]".equals(row.get(2)), "Unexpected bounded Oracle value");
            }
            refused("CONNECTION_EXPLORER_TABLE_NOT_VISIBLE",
                    () -> explorer.preview(pdb, NODE, PDB, PDB_OWNER, "PRIVATE_ITEMS", 1));
            require(names(explorer.browse(root, NODE, ROOT, ROOT_OWNER, null, null, 3)).equals(List.of("ROOT_VISIBLE")),
                    "Unexpected root table visibility");
            var rootPreview = explorer.preview(root, NODE, ROOT, ROOT_OWNER, "ROOT_VISIBLE", 1);
            require(rootPreview.rows().equals(List.of(List.of("17"))) && !rootPreview.truncated(),
                    "Unexpected root preview");
            refused("CONNECTION_EXPLORER_AUTHENTICATION_REJECTED", () -> explorer.browse(
                    connection("bad", args[0], PDB_READER, "not-the-fixture-password"), NODE,
                    null, null, null, null, 1));
        }
        System.out.println("PASS Oracle PDB and CDB-root catalogs, scoped grants, quoted table and column cursors, "
                + "native details, PostgreSQL projection, bounded preview, cross-container isolation and bad login refusal");
    }

    private static ConnectionRegistry.Definition connection(String id, String url, String user, String password) {
        var role = ConnectionRegistry.Role.SOURCE;
        return new ConnectionRegistry.Definition(id, REVISION, id, "ORACLE", url, user, password,
                "", "", null).forRole(role);
    }

    private static void verifyScope(ConnectionExplorer explorer, ConnectionRegistry.Definition connection,
                                    String catalog, String otherCatalog) {
        var page = explorer.browse(connection, NODE, null, null, null, null, 2);
        require(page.kind() == ConnectionExplorer.Kind.CATALOG && names(page).equals(List.of(catalog)),
                "Unexpected Oracle container catalog");
        refused("CONNECTION_EXPLORER_SCOPE_NOT_VISIBLE",
                () -> explorer.browse(connection, NODE, otherCatalog, null, null, null, 2));
    }

    private static Set<String> schemas(ConnectionExplorer explorer, ConnectionRegistry.Definition connection, String catalog) {
        var names = new HashSet<String>();
        String cursor = null;
        for (int i = 0; i < 8; i++) {
            var page = explorer.browse(connection, NODE, catalog, null, null, cursor, 50);
            require(page.kind() == ConnectionExplorer.Kind.SCHEMA, "Unexpected Oracle schema page");
            names.addAll(names(page));
            cursor = page.next();
            if (cursor == null) return names;
        }
        throw new AssertionError("Oracle fixture schema page bound exceeded");
    }

    private static List<String> names(ConnectionExplorer.Page page) {
        return page.items().stream().map(ConnectionExplorer.Item::name).toList();
    }

    private static void refused(String code, Runnable attempt) {
        try {
            attempt.run();
        } catch (RuntimeException rejected) {
            require(code.equals(rejected.getMessage()), "Unexpected Oracle Explorer refusal: " + rejected.getMessage());
            return;
        }
        throw new AssertionError("Expected Oracle Explorer refusal: " + code);
    }

    private static void require(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }
}
