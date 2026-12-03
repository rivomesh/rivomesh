package io.github.rivomesh;

import java.sql.*;
import java.util.*;

/** Physical-schema ownership protects table writers even when different URLs alias one destination. */
public final class TargetOwnership {
    public static final String TABLE="_rivomesh_owner_v3";
    public static final String CURRENT_TABLE="_rivomesh_owner";

    public static boolean reserved(String table) {
        return TABLE.equalsIgnoreCase(table) || CURRENT_TABLE.equalsIgnoreCase(table);
    }

    public static void requirePostgresLayout(Connection connection, String schema) throws SQLException {
        requirePostgresLayout(connection, schema, false);
    }

    public static String postgresRowSecurity(boolean openGauss) {
        return openGauss ? "(COALESCE('enable_rowsecurity=true'=ANY(c.reloptions),false) OR EXISTS"
                + " (SELECT 1 FROM pg_catalog.pg_rlspolicy p WHERE p.polrelid=c.oid))" : "c.relrowsecurity";
    }

    public static void requirePostgresLayout(Connection connection, String schema, boolean openGauss) throws SQLException {
        requirePostgresLayout(connection, schema, postgresRowSecurity(openGauss));
    }

    public static void requireMppLayout(Connection connection, String schema) throws SQLException {
        // Greenplum 6's coordinator catalog has no row-security flag. Newer coordinators expose it.
        requirePostgresLayout(connection, schema, "COALESCE((row_to_json(c)->>'relrowsecurity')::boolean,false)");
    }

    private static void requirePostgresLayout(Connection connection, String schema, String rowSecurity) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT c.relname,c.relkind,c.relpersistence,%s
                FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                WHERE n.nspname=? AND c.relname IN (?,?)
                """.formatted(rowSecurity))) {
            query.setQueryTimeout(5);
            query.setString(1, schema);
            query.setString(2, TABLE);
            query.setString(3, CURRENT_TABLE);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    if (TABLE.equals(rows.getString(1)))
                        throw new IllegalStateException("POSTGRES_OWNERSHIP_MIGRATION_REQUIRED");
                    if (!"r".equals(rows.getString(2)) || !"p".equals(rows.getString(3)) || rows.getBoolean(4))
                        throw new IllegalStateException("POSTGRES_OWNERSHIP_OBJECT_INVALID");
                }
            }
        }
    }
    private static final String COLUMNS=" (table_name VARCHAR(128) NOT NULL PRIMARY KEY,pipeline_id VARCHAR(128) NOT NULL,subscription_id VARCHAR(128) NOT NULL,generation VARCHAR(128) NOT NULL)";
    private TargetOwnership(){}
    private static boolean mysql(Connection c)throws SQLException{return c.getMetaData().getDatabaseProductName().toLowerCase(Locale.ROOT).contains("mysql");}
    private static String q(Connection c,String name)throws SQLException{return mysql(c)?Sql.mysql(name):Sql.pg(name);}
    private static String table(Connection c,String schema,String ownershipTable)throws SQLException{return q(c,schema)+"."+q(c,ownershipTable);}
    public static void initialize(Connection c,String schema,boolean avoidRedundantDdl,String ownershipTable)throws SQLException{
        boolean dm=io.github.rivomesh.cdc.DmProfile.product(c);
        boolean db2=io.github.rivomesh.cdc.Db2Profile.product(c);
        boolean sqlServer=io.github.rivomesh.cdc.SqlServerSinkProfile.product(c);
        boolean oracle=io.github.rivomesh.cdc.OracleSinkProfile.product(c);
        boolean gbase8s=io.github.rivomesh.cdc.Gbase8sProfile.product(c);
        // OceanBase can serialize even no-op DDL behind recovery. Keep ownership/engine checks below.
        if(db2?!io.github.rivomesh.cdc.Db2Profile.tableExists(c,schema,ownershipTable):sqlServer?!io.github.rivomesh.cdc.SqlServerSinkProfile.tableExists(c,schema,ownershipTable):oracle?!io.github.rivomesh.cdc.OracleSinkProfile.tableExists(c,schema,ownershipTable):gbase8s?!io.github.rivomesh.cdc.Gbase8sProfile.tableExists(c,ownershipTable):dm?!io.github.rivomesh.cdc.DmProfile.tableExists(c,schema,ownershipTable):!avoidRedundantDdl||!io.github.rivomesh.cdc.OceanBaseProfile.tableExists(c,schema,ownershipTable))try(Statement st=c.createStatement()){st.execute((dm||oracle||sqlServer||db2?"CREATE TABLE ":"CREATE TABLE IF NOT EXISTS ")+table(c,schema,ownershipTable)+COLUMNS+(mysql(c)?" ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin":gbase8s?" LOCK MODE ROW":""));}
        catch(SQLException e){if(sqlServer&&e.getErrorCode()==2714||oracle&&e.getErrorCode()==955||dm&&e.getErrorCode()==-2124||Arrays.asList("42P07","42710","23505").contains(e.getSQLState()))throw new SQLTransactionRollbackException("TARGET_OWNERSHIP_CATALOG_RETRY","40001",e);throw e;}
        if(db2)io.github.rivomesh.cdc.Db2Profile.requireNoTriggers(c,schema,ownershipTable);
        if(oracle)io.github.rivomesh.cdc.OracleSinkProfile.checkDependencies(c,schema,ownershipTable);
        if(sqlServer)io.github.rivomesh.cdc.SqlServerSinkProfile.checkDependencies(c,schema,ownershipTable);
        if(gbase8s)io.github.rivomesh.cdc.Gbase8sProfile.requireControlTable(c,ownershipTable,List.of("table_name"));
        if(mysql(c))try(PreparedStatement p=c.prepareStatement("SELECT ENGINE FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=?")){
            p.setString(1,schema);p.setString(2,ownershipTable);try(ResultSet rs=p.executeQuery()){if(!rs.next()||!"InnoDB".equalsIgnoreCase(rs.getString(1)))throw new IllegalStateException("TARGET_OWNERSHIP_ENGINE_NOT_TRANSACTIONAL");}
        }
    }
    public static void createUnclaimedPostgres(Connection c,String schema)throws SQLException{
        if(c.getAutoCommit()||!"PostgreSQL".equals(c.getMetaData().getDatabaseProductName()))throw new IllegalStateException("ADOPTION_TARGET_PROFILE_UNSUPPORTED");
        requirePostgresLayout(c,schema);
        try(Statement sql=c.createStatement()){sql.execute("CREATE TABLE "+table(c,schema,CURRENT_TABLE)+COLUMNS);}
    }
    private static boolean matches(Connection c,String schema,String name,String pipeline,String subscription,String generation,boolean lock,String ownershipTable)throws SQLException{
        boolean hinted=lock&&io.github.rivomesh.cdc.SqlServerSinkProfile.product(c);
        try(PreparedStatement p=c.prepareStatement("SELECT pipeline_id,subscription_id,generation FROM "+table(c,schema,ownershipTable)+(hinted?" WITH (UPDLOCK,HOLDLOCK)":"")+" WHERE table_name=?"+(lock&&!hinted?(io.github.rivomesh.cdc.Db2Profile.product(c)?io.github.rivomesh.cdc.Db2Profile.UPDATE_LOCK:" FOR UPDATE"):""))){
            p.setString(1,name);try(ResultSet rs=p.executeQuery()){if(!rs.next())return false;if(!pipeline.equals(rs.getString(1))||!subscription.equals(rs.getString(2))||!generation.equals(rs.getString(3)))throw new IllegalStateException("DESTINATION_ALREADY_OWNED");return true;}
        }
    }
    public static void claim(Connection c,String schema,String name,String pipeline,String subscription,String generation,String ownershipTable)throws SQLException{
        if(reserved(name))throw new IllegalArgumentException("RESERVED_TARGET_TABLE_NAME");
        if(matches(c,schema,name,pipeline,subscription,generation,true,ownershipTable))return;
        try(PreparedStatement p=c.prepareStatement("INSERT INTO "+table(c,schema,ownershipTable)+" (table_name,pipeline_id,subscription_id,generation) VALUES (?,?,?,?)")){
            p.setString(1,name);p.setString(2,pipeline);p.setString(3,subscription);p.setString(4,generation);p.executeUpdate();
        }catch(SQLException e){if("23505".equals(e.getSQLState())||e.getErrorCode()==1062||((e.getErrorCode()==2601||e.getErrorCode()==2627)&&io.github.rivomesh.cdc.SqlServerSinkProfile.product(c))||e.getErrorCode()==1&&io.github.rivomesh.cdc.OracleSinkProfile.product(c)||io.github.rivomesh.cdc.DmProfile.product(c)&&io.github.rivomesh.cdc.DmProfile.unique(e)||io.github.rivomesh.cdc.Gbase8sProfile.product(c)&&io.github.rivomesh.cdc.Gbase8sProfile.unique(e))throw new IllegalStateException("DESTINATION_ALREADY_OWNED",e);throw e;}
    }
    public static void verify(Connection c,String schema,String name,String pipeline,String subscription,String generation,String ownershipTable)throws SQLException{
        if(!matches(c,schema,name,pipeline,subscription,generation,false,ownershipTable))throw new IllegalStateException("DESTINATION_OWNERSHIP_LOST");
    }
    public static void lockAndVerify(Connection c,String schema,String name,String pipeline,String subscription,String generation,String ownershipTable)throws SQLException{
        if(!matches(c,schema,name,pipeline,subscription,generation,true,ownershipTable))throw new IllegalStateException("DESTINATION_OWNERSHIP_LOST");
    }
}
