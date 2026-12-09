package io.github.rivomesh.cdc;

import io.github.rivomesh.MysqlCatalogSnapshot;

import java.sql.*;
import java.util.*;

/** MySQL-mode user tenant; an OceanBase target is never accepted from its wire version alone. */
public final class OceanBaseProfile {
    public static final String IDENTITY_SQL = "SELECT VERSION(),@@ob_compatibility_mode,effective_tenant_id()";
    public static final String USER_TENANT_REQUIRED = "OCEANBASE_MYSQL_USER_TENANT_REQUIRED";
    private static final int PROBE_TIMEOUT_MILLIS = 10_000;

    private OceanBaseProfile(){}

    public static MysqlCatalogSnapshot.Profile snapshot() {
        return new MysqlCatalogSnapshot.Profile(connection -> {
            String tenant = check(connection).get("tenantId");
            String server = MysqlCatalogSnapshot.observeIdentity(connection, "SELECT @@server_uuid");
            return tenant.isEmpty() ? server : server + "/" + tenant;
        }, true, Set.of("InnoDB", "OceanBase"));
    }

    public static Map<String,String> check(Connection connection)throws SQLException{
        var result = new LinkedHashMap<>(observe(connection));
        // Weak reads can return a stale checkpoint after an uncertain commit.
        try(ProbeTimeout ignored=limitNetworkTimeout(connection);Statement sql=connection.createStatement()){
            sql.execute("SET ob_read_consistency='STRONG'");
        }
        result.put("readConsistency","STRONG");
        return result;
    }
    public static Map<String,String> observe(Connection connection)throws SQLException{
        String version,mode;long tenant;
        try(ProbeTimeout ignored=limitNetworkTimeout(connection);Statement sql=connection.createStatement()){
            try(ResultSet rows=sql.executeQuery(IDENTITY_SQL)){
                if(!rows.next())throw new SQLException("OCEANBASE_IDENTITY_UNAVAILABLE","0A000");
                version=rows.getString(1);mode=rows.getString(2);tenant=rows.getLong(3);
                validate(version,mode,tenant);
            }
        }catch(SQLException failure){
            if(failure.getErrorCode()==1193)throw new IllegalArgumentException(USER_TENANT_REQUIRED,failure);
            throw failure;
        }
        return Map.of("version",version,"mode",mode,"tenantId",Long.toString(tenant));
    }
    public static void checkSourceCollation(Connection connection, String sourceProduct) throws SQLException {
        if (!"ORACLE".equals(sourceProduct)) return;
        // Oracle VARCHAR2 keys preserve case, trailing spaces and distinct Unicode encodings.
        String sql="SELECT (_utf8mb4'A' COLLATE utf8mb4_0900_bin = _utf8mb4'A '),"
                +"(_utf8mb4'A' COLLATE utf8mb4_0900_bin = _utf8mb4'a'),"
                +"(_utf8mb4 0xC3A9 COLLATE utf8mb4_0900_bin = _utf8mb4 0x65CC81)";
        final String error="OCEANBASE_ORACLE_BINARY_COLLATION_REQUIRED";
        try(ProbeTimeout ignored=limitNetworkTimeout(connection);Statement statement=connection.createStatement();
            ResultSet rows=statement.executeQuery(sql)){
            if(!rows.next()||rows.getInt(1)!=0||rows.getInt(2)!=0||rows.getInt(3)!=0)
                throw new IllegalStateException(error);
        }catch(SQLException failure){
            if(failure.getErrorCode()==1273)throw new IllegalStateException(error,failure);
            throw failure;
        }
    }
    @FunctionalInterface
    private interface ProbeTimeout extends AutoCloseable {
        @Override void close() throws SQLException;
    }

    private static ProbeTimeout limitNetworkTimeout(Connection connection) throws SQLException {
        // Connector/J's statement timer can mask a disconnect after the driver closes its query session.
        int previous=connection.getNetworkTimeout();
        if(previous>0&&previous<=PROBE_TIMEOUT_MILLIS)return ()->{};
        connection.setNetworkTimeout(Runnable::run,PROBE_TIMEOUT_MILLIS);
        return ()->{if(!connection.isClosed())connection.setNetworkTimeout(Runnable::run,previous);};
    }
    public static boolean databaseExists(Connection connection,String database)throws SQLException{
        try(PreparedStatement sql=connection.prepareStatement("SELECT 1 FROM information_schema.SCHEMATA WHERE SCHEMA_NAME=? LIMIT 1")){sql.setString(1,database);try(ResultSet rows=sql.executeQuery()){return rows.next();}}
    }
    public static boolean tableExists(Connection connection,String database,String table)throws SQLException{
        try(PreparedStatement sql=connection.prepareStatement("SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND TABLE_TYPE='BASE TABLE' LIMIT 1")){sql.setString(1,database);sql.setString(2,table);try(ResultSet rows=sql.executeQuery()){return rows.next();}}
    }
    public static boolean retryable(Throwable failure) {
        if (!(failure instanceof SQLException sql)) return false;
        return switch (sql.getErrorCode()) {
            // Timeout, temporary memory pressure, leader changes, and migrating replicas.
            case 4012, 4030, 4038, 4138, 4225, 6231 -> "HY000".equals(sql.getSQLState());
            case 6235 -> "25000".equals(sql.getSQLState());
            default -> false;
        };
    }
    static void validate(String version,String mode,long tenant){
        if(version==null||version.length()>256||!version.toLowerCase(Locale.ROOT).contains("oceanbase")||!"MYSQL".equalsIgnoreCase(mode)||tenant<=1)throw new IllegalArgumentException(USER_TENANT_REQUIRED);
    }
}
