package io.github.rivomesh.platform;

import io.github.rivomesh.PgWorkspaceCatalog;
import io.github.rivomesh.api.JdbcRelationProvider;
import io.github.rivomesh.api.JdbcWorkspaceProvider.CatalogQuery;
import io.github.rivomesh.api.JdbcWorkspaceProvider.ObjectKind;
import io.github.rivomesh.api.JdbcWorkspaceProvider.CatalogProtocol;
import io.github.rivomesh.api.JdbcWorkspaceProvider.RelationReader;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

public final class GaussFamilyRelationProvider implements JdbcRelationProvider {
    private static final String GAUSSDB_OBJECTS = "pg_catalog.pg_class AS c JOIN pg_catalog.pg_namespace AS s ON s.oid=c.relnamespace";
    private static final String GAUSSDB_RELATIONS = "c.relkind IN ('r','v','m','f','p')";
    private static final String GAUSSDB_OBJECT_ACCESS = "(pg_catalog.has_any_column_privilege(c.oid,'SELECT,INSERT,UPDATE,REFERENCES')"
            + " OR pg_catalog.has_table_privilege(c.oid,'DELETE,TRUNCATE,TRIGGER'))";

    @Override public String catalogCapability(String product) {
        return "GAUSSDB".equals(product) ? "LOCAL_GAUSSDB" : null;
    }

    @Override public CatalogQuery distributedCatalog(String product, ObjectKind kind, String schema, String table) {
        if (!"GAUSSDB".equals(product) || kind == ObjectKind.SCHEMA) return null;
        var filters = new ArrayList<>(List.of(match("s.nspname"), GAUSSDB_RELATIONS,
                "pg_catalog.has_schema_privilege(s.oid,'USAGE')", GAUSSDB_OBJECT_ACCESS));
        if (kind == ObjectKind.TABLE) {
            return new CatalogQuery(GAUSSDB_OBJECTS, "c.relname", "CASE c.relkind WHEN 'v' THEN 'VIEW' "
                    + "WHEN 'm' THEN 'MATERIALIZED VIEW' WHEN 'f' THEN 'FOREIGN TABLE' ELSE 'BASE TABLE' END",
                    "NULL", filters, List.of(schema));
        }
        filters.add(match("c.relname"));
        filters.add("a.attnum>0 AND NOT a.attisdropped");
        filters.add("pg_catalog.has_column_privilege(c.oid,a.attnum,'SELECT,INSERT,UPDATE,REFERENCES')");
        return new CatalogQuery(GAUSSDB_OBJECTS + " JOIN pg_catalog.pg_attribute AS a ON a.attrelid=c.oid",
                "a.attname", "pg_catalog.format_type(a.atttypid,a.atttypmod)", "a.attnum",
                filters, List.of(schema, table));
    }


    private static String match(String expression) {
        var dialect = PgWorkspaceCatalog.INSTANCE;
        return dialect.orderedName(expression) + " = " + dialect.orderedName("?");
    }

    @Override public Set<String> products() { return Set.of("OPENGAUSS", "GAUSSDB"); }

    @Override public CatalogProtocol fallbackProtocol() { return CatalogProtocol.COMPATIBLE_PG; }

    @Override public RelationReader reader(String product, Topology topology) {
        boolean commercial = "GAUSSDB".equals(product);
        if (commercial && topology != Topology.STANDALONE) return DistributedGaussCatalog::read;
        return (connection, catalog, schema, table, kind, projection) ->
                OpenGaussCatalog.read(connection, catalog, schema, table, kind, projection, commercial);
    }
}
