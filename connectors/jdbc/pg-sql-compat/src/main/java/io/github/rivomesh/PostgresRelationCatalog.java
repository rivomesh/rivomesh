package io.github.rivomesh;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/** Relation and foreign-key checks shared by PostgreSQL and compatible catalogs. */
public final class PostgresRelationCatalog {
    private PostgresRelationCatalog() {}

    public static boolean matchesDatabaseProduct(String lowercaseName) {
        return lowercaseName.contains("postgresql");
    }

    public static String rowSecurity(boolean openGauss) {
        return openGauss ? "(COALESCE('enable_rowsecurity=true'=ANY(c.reloptions),false) OR EXISTS"
                + " (SELECT 1 FROM pg_catalog.pg_rlspolicy p WHERE p.polrelid=c.oid))" : "c.relrowsecurity";
    }

    public static String verifyRelation(Connection c,String schema,String name,boolean openGauss)throws SQLException{
        String query="""
                SELECT c.oid::text,%s,c.relkind,
                  EXISTS(SELECT 1 FROM pg_catalog.pg_trigger g WHERE g.tgrelid=c.oid AND NOT g.tgisinternal),
                  EXISTS(SELECT 1 FROM pg_catalog.pg_inherits i WHERE i.inhrelid=c.oid OR i.inhparent=c.oid),
                  EXISTS(SELECT 1 FROM pg_catalog.pg_rewrite r WHERE r.ev_class=c.oid AND r.rulename<>'_RETURN')
                FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname=? AND c.relname=?
                """.formatted(rowSecurity(openGauss));
        try(PreparedStatement p=c.prepareStatement(query)){
            p.setString(1,schema);
            p.setString(2,name);
            try(ResultSet r=p.executeQuery()){
                if(!r.next()||r.getBoolean(2)||!"r".equals(r.getString(3))
                        ||r.getBoolean(4)||r.getBoolean(5)||r.getBoolean(6))
                    throw new IllegalStateException("REPAIR_DEPENDENCY_PLAN_REQUIRED");
                return r.getString(1);
            }
        }
    }

    public static List<List<String>> foreignKeys(Connection c,String oid,Set<String> reviewedOids)throws SQLException{
        String sql="""
                SELECT f.oid::text,f.conrelid::text,f.confrelid::text,pg_catalog.pg_get_constraintdef(f.oid)
                FROM pg_catalog.pg_constraint f
                WHERE f.contype='f' AND (f.conrelid=?::oid OR f.confrelid=?::oid)
                ORDER BY f.oid
                """;
        try(PreparedStatement p=c.prepareStatement(sql)){
            p.setString(1,oid);
            p.setString(2,oid);
            try(ResultSet r=p.executeQuery()){
                var result=new ArrayList<List<String>>();
                while(r.next()){
                    String child=r.getString(2),parent=r.getString(3);
                    if(!reviewedOids.contains(child)||!reviewedOids.contains(parent))
                        throw new IllegalStateException("REPAIR_DEPENDENCY_PLAN_REQUIRED");
                    result.add(List.of(r.getString(1),child,parent,r.getString(4)));
                }
                return result;
            }
        }
    }

    public static void requireOwnershipLayout(Connection connection, String schema, String rowSecurity,
                                              String legacyTable, String currentTable) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT c.relname,c.relkind,c.relpersistence,%s
                FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname=? AND c.relname IN (?,?)
                """.formatted(rowSecurity))) {
            query.setQueryTimeout(5);
            query.setString(1, schema);
            query.setString(2, legacyTable);
            query.setString(3, currentTable);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    if (legacyTable.equals(rows.getString(1)))
                        throw new IllegalStateException("POSTGRES_OWNERSHIP_MIGRATION_REQUIRED");
                    if (!"r".equals(rows.getString(2)) || !"p".equals(rows.getString(3)) || rows.getBoolean(4))
                        throw new IllegalStateException("POSTGRES_OWNERSHIP_OBJECT_INVALID");
                }
            }
        }
    }

    public static void requirePlainBaselineTable(Connection c, String schema, String table,
                                                 boolean compatibleCatalog) throws SQLException {
        String plainTable=compatibleCatalog ? """
                r.parttype='n' AND COALESCE('orientation=row'=ANY(r.reloptions),true)
                    AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_attrdef d WHERE d.adrelid=r.oid)
                """:"""
                NOT r.relispartition
                    AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute a WHERE a.attrelid=r.oid AND a.attnum>0
                        AND NOT a.attisdropped AND (a.attgenerated<>'' OR a.attidentity<>''))
                """;
        try(var query=c.prepareStatement("""
                SELECT r.relpersistence='p' AND %s
                    AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_constraint k WHERE k.conrelid=r.oid AND k.contype NOT IN ('p','n'))
                    AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_index i WHERE i.indrelid=r.oid AND i.indisunique AND NOT i.indisprimary)
                FROM pg_catalog.pg_class r JOIN pg_catalog.pg_namespace n ON n.oid=r.relnamespace
                WHERE n.nspname=? AND r.relname=?
                """.formatted(plainTable))){
            query.setString(1,schema);
            query.setString(2,table);
            try(var row=query.executeQuery()){
                if(!row.next()||!row.getBoolean(1))throw new IllegalStateException("TARGET_BASELINE_UNSUPPORTED_TABLE");
            }
        }
    }

    public static void requireNoImportedKeys(Connection c, String schema, String table) throws SQLException {
        // The bundled driver's metadata query uses a function alias rejected by Dolphin mode.
        String query="SELECT 1 FROM pg_catalog.pg_constraint f "
                +"JOIN pg_catalog.pg_class t ON t.oid=f.conrelid "
                +"JOIN pg_catalog.pg_namespace n ON n.oid=t.relnamespace "
                +"WHERE f.contype='f' AND n.nspname=? AND t.relname=? LIMIT 1";
        try(PreparedStatement statement=c.prepareStatement(query)){
            statement.setString(1,schema);
            statement.setString(2,table);
            try(ResultSet rows=statement.executeQuery()){
                if(rows.next())throw new IllegalStateException("TARGET_FOREIGN_KEYS_REQUIRE_PLAN");
            }
        }
    }
}
