package io.github.rivomesh.cdc;

import java.sql.*;
import java.util.*;
import java.util.regex.*;

/** Reject side effects outside a reviewed table delta. No automatic dependency rewriting. */
final class RepairDependencies {
    private RepairDependencies(){}
    static void verify(Connection c,TargetProduct product,String schema,String name,String qualified)throws Exception{
        if(product==TargetProduct.MYSQL)mysqlVisibility(c);
        if(product==TargetProduct.POSTGRESQL){
            lockAndVerifyPostgres(c,schema,name,qualified,false,false);
            return;
        }
        DatabaseMetaData metadata=c.getMetaData();
        try(ResultSet keys=metadata.getImportedKeys(product==TargetProduct.MYSQL?schema:c.getCatalog(),product==TargetProduct.MYSQL?null:schema,name)){if(keys.next())throw new IllegalStateException("REPAIR_DEPENDENCY_PLAN_REQUIRED");}
        try(ResultSet keys=metadata.getExportedKeys(product==TargetProduct.MYSQL?schema:c.getCatalog(),product==TargetProduct.MYSQL?null:schema,name)){if(keys.next())throw new IllegalStateException("REPAIR_DEPENDENCY_PLAN_REQUIRED");}
        try(PreparedStatement p=c.prepareStatement("SELECT 1 FROM INFORMATION_SCHEMA.TRIGGERS WHERE EVENT_OBJECT_SCHEMA=? AND EVENT_OBJECT_TABLE=?")){p.setString(1,schema);p.setString(2,name);try(ResultSet rows=p.executeQuery()){if(rows.next())throw new IllegalStateException("REPAIR_DEPENDENCY_PLAN_REQUIRED");}}
    }
    static void lockAndVerifyPostgres(Connection c,String schema,String name,String qualified,
                                      boolean gaussCatalog,boolean noWait)throws SQLException {
        try(Statement lock=c.createStatement()){
            lock.execute("LOCK TABLE "+qualified+" IN SHARE ROW EXCLUSIVE MODE"+(noWait?" NOWAIT":""));
        }
        String oid=verifyPostgresRelation(c,schema,name,gaussCatalog);
        postgresTruncateForeignKeys(c,oid,Set.of());
    }

    static String verifyPostgresRelation(Connection c,String schema,String name)throws SQLException{
        return verifyPostgresRelation(c,schema,name,false);
    }

    private static String verifyPostgresRelation(Connection c,String schema,String name,boolean openGauss)throws SQLException{
        String query="""
                SELECT c.oid::text,%s,c.relkind,
                  EXISTS(SELECT 1 FROM pg_catalog.pg_trigger g WHERE g.tgrelid=c.oid AND NOT g.tgisinternal),
                  EXISTS(SELECT 1 FROM pg_catalog.pg_inherits i WHERE i.inhrelid=c.oid OR i.inhparent=c.oid),
                  EXISTS(SELECT 1 FROM pg_catalog.pg_rewrite r WHERE r.ev_class=c.oid AND r.rulename<>'_RETURN')
                FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname=? AND c.relname=?
                """.formatted(io.github.rivomesh.TargetOwnership.postgresRowSecurity(openGauss));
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

    static List<List<String>> postgresTruncateForeignKeys(Connection c,String oid,Set<String> reviewedOids)throws SQLException{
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

    /** Direct grants only initially; role-only grants/partial revokes require a richer visibility plan. */
    static void mysqlVisibility(Connection c)throws Exception{
        boolean select=false,trigger=false;Pattern global=Pattern.compile("^GRANT (.+) ON \\*\\.\\* TO .+$",Pattern.CASE_INSENSITIVE);
        try(Statement statement=c.createStatement();ResultSet rows=statement.executeQuery("SHOW GRANTS")){
            while(rows.next()){
                String grant=rows.getString(1);if(grant.toUpperCase(Locale.ROOT).startsWith("REVOKE "))throw new IllegalStateException("REPAIR_METADATA_VISIBILITY_REQUIRED");Matcher match=global.matcher(grant);if(!match.matches())continue;
                Set<String> privileges=new HashSet<>(Arrays.asList(match.group(1).toUpperCase(Locale.ROOT).split(",\\s*")));boolean all=privileges.contains("ALL PRIVILEGES");select|=all||privileges.contains("SELECT");trigger|=all||privileges.contains("TRIGGER");
            }
        }
        if(!select||!trigger)throw new IllegalStateException("REPAIR_METADATA_VISIBILITY_REQUIRED");
    }
}
