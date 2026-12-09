package io.github.rivomesh;

import io.github.rivomesh.api.JdbcLegacyWriter;
import io.github.rivomesh.api.JdbcOwnershipLayout;
import io.github.rivomesh.cdc.JdbcTargets;
import io.github.rivomesh.cdc.JdbcVendorProfiles;

import java.sql.*;
import java.util.*;

/** Physical-schema ownership protects table writers even when different URLs alias one destination. */
public final class TargetOwnership {
    public static final String TABLE=JdbcOwnershipLayout.LEGACY_TABLE;
    public static final String CURRENT_TABLE=JdbcOwnershipLayout.CURRENT_TABLE;

    public static boolean reserved(String table) {
        return TABLE.equalsIgnoreCase(table) || CURRENT_TABLE.equalsIgnoreCase(table);
    }

    public static void requireCatalogLayout(Connection connection, String schema) throws SQLException {
        requireCatalogLayout(connection, schema, false);
    }

    public static void requireCatalogLayout(Connection connection, String schema, boolean compatibleCatalog) throws SQLException {
        PgRelationChecks.catalog(compatibleCatalog).requireCurrentOwnership(connection, schema);
    }

    public static void requireCatalogLayout(Connection connection, String schema, String rowSecurity) throws SQLException {
        PgRelationChecks.requireOwnership(connection, schema, rowSecurity);
    }
    private TargetOwnership(){}
    private static String table(Connection connection, String schema, String ownershipTable) throws SQLException {
        return qualified(JdbcTargets.physicalWriter(connection), schema, ownershipTable);
    }

    private static String qualified(JdbcLegacyWriter writer, String schema, String ownershipTable) {
        return writer == null ? Sql.pg(schema) + "." + Sql.pg(ownershipTable)
                : writer.quoteOwnedIdentifier(schema) + "." + writer.quoteOwnedIdentifier(ownershipTable);
    }

    public static void initialize(Connection connection, String schema, boolean avoidRedundantDdl,
                                  String ownershipTable, JdbcLegacyWriter configuredWriter) throws SQLException {
        var sqlTarget = JdbcVendorProfiles.sqlTarget(connection);
        var writer = JdbcTargets.physicalWriter(connection);
        boolean exists = sqlTarget != null ? sqlTarget.tableExists(connection, schema, ownershipTable)
                : avoidRedundantDdl && configuredWriter != null && configuredWriter.baseTableExists(connection, schema, ownershipTable);
        if (!exists) {
            String create = "CREATE TABLE IF NOT EXISTS "
                    + qualified(writer, schema, ownershipTable) + JdbcOwnershipLayout.COLUMNS
                    + (writer == null ? "" : writer.tableStorage(null));
            String sql = sqlTarget == null ? create : sqlTarget.createSql(create);
            try (Statement statement = connection.createStatement()) {
                statement.execute(sql);
            } catch (SQLException failure) {
                if (sqlTarget != null && sqlTarget.retryCreate(failure,sql)
                        || Arrays.asList("42P07","42710","23505").contains(failure.getSQLState()))
                    throw new SQLTransactionRollbackException("TARGET_OWNERSHIP_CATALOG_RETRY","40001",failure);
                throw failure;
            }
        }
        if (sqlTarget != null) sqlTarget.requireOwnershipTable(connection, schema, ownershipTable);
        if (writer != null)
            writer.requireTransactionalTable(connection, schema, ownershipTable, "TARGET_OWNERSHIP_ENGINE_NOT_TRANSACTIONAL");
    }

    private static boolean matches(Connection c,String schema,String name,String pipeline,String subscription,String generation,boolean lock,String ownershipTable)throws SQLException{
        var sqlTarget=lock?JdbcVendorProfiles.sqlTarget(c):null;
        String relation=table(c,schema,ownershipTable);
        String suffix="";
        if(lock){
            if(sqlTarget!=null)relation=sqlTarget.lockedTable(relation);
            suffix=sqlTarget==null?" FOR UPDATE":sqlTarget.updateLock();
        }
        try(PreparedStatement p=c.prepareStatement("SELECT pipeline_id,subscription_id,generation FROM "+relation+" WHERE table_name=?"+suffix)){
            p.setString(1,name);try(ResultSet rs=p.executeQuery()){if(!rs.next())return false;if(!pipeline.equals(rs.getString(1))||!subscription.equals(rs.getString(2))||!generation.equals(rs.getString(3)))throw new IllegalStateException("DESTINATION_ALREADY_OWNED");return true;}
        }
    }
    public static void claim(Connection c,String schema,String name,String pipeline,String subscription,String generation,String ownershipTable)throws SQLException{
        if(reserved(name))throw new IllegalArgumentException("RESERVED_TARGET_TABLE_NAME");
        if(matches(c,schema,name,pipeline,subscription,generation,true,ownershipTable))return;
        try(PreparedStatement p=c.prepareStatement("INSERT INTO "+table(c,schema,ownershipTable)+" (table_name,pipeline_id,subscription_id,generation) VALUES (?,?,?,?)")){
            p.setString(1,name);p.setString(2,pipeline);p.setString(3,subscription);p.setString(4,generation);p.executeUpdate();
        }catch(SQLException e){if("23505".equals(e.getSQLState())||JdbcTargets.legacyDuplicateKey(e)||nativeDuplicateKey(c,e))throw new IllegalStateException("DESTINATION_ALREADY_OWNED",e);throw e;}
    }
    private static boolean nativeDuplicateKey(Connection c,SQLException failure)throws SQLException{
        var sqlTarget=JdbcVendorProfiles.sqlTarget(c);
        return sqlTarget!=null&&sqlTarget.duplicateKey(failure);
    }
    public static void verify(Connection c,String schema,String name,String pipeline,String subscription,String generation,String ownershipTable)throws SQLException{
        if(!matches(c,schema,name,pipeline,subscription,generation,false,ownershipTable))throw new IllegalStateException("DESTINATION_OWNERSHIP_LOST");
    }
    public static void lockAndVerify(Connection c,String schema,String name,String pipeline,String subscription,String generation,String ownershipTable)throws SQLException{
        if(!matches(c,schema,name,pipeline,subscription,generation,true,ownershipTable))throw new IllegalStateException("DESTINATION_OWNERSHIP_LOST");
    }

    public static int release(Connection c, String schema, String name, String pipeline, String subscription,
                              String generation, String ownershipTable) throws SQLException {
        try (var delete = c.prepareStatement("DELETE FROM " + table(c, schema, ownershipTable)
                + " WHERE table_name=? AND pipeline_id=? AND subscription_id=? AND generation=?")) {
            delete.setString(1, name);
            delete.setString(2, pipeline);
            delete.setString(3, subscription);
            delete.setString(4, generation);
            return delete.executeUpdate();
        }
    }

    public static void rename(Connection c, String schema, String before, String after, String pipeline,
                              String subscription, String generation, String ownershipTable) throws SQLException {
        if (reserved(after)) throw new IllegalArgumentException("RESERVED_TARGET_TABLE_NAME");
        lockAndVerify(c,schema,before,pipeline,subscription,generation,ownershipTable);
        try (var update = c.prepareStatement("UPDATE "+table(c,schema,ownershipTable)+" SET table_name=? WHERE table_name=?")) {
            update.setString(1,after);
            update.setString(2,before);
            if (update.executeUpdate()!=1) throw new IllegalStateException("DESTINATION_OWNERSHIP_LOST");
        }
    }
}
