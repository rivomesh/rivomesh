package io.github.rivomesh;

import java.lang.reflect.InvocationTargetException;
import java.sql.*;
import java.util.Map;
import java.util.Properties;

/** Select the requested driver explicitly when several PostgreSQL-protocol drivers coexist. */
public final class JdbcConnections {
    private JdbcConnections(){}

    public static final class DriverFailure extends SQLException {
        private DriverFailure(String code,Throwable cause){super(code,"0A000",cause);}
    }

    public static Connection open(String driver,String url,String username,String password)throws SQLException{
        return open(driver, url, username, password, Map.of());
    }

    public static Connection open(String driver, String url, String username, String password,
                                  Map<String, String> driverProperties) throws SQLException {
        try{
            Driver instance=Class.forName(driver).asSubclass(Driver.class).getDeclaredConstructor().newInstance();
            Properties properties = new Properties();
            properties.putAll(driverProperties);
            if (username != null) properties.setProperty("user", username);
            if (password != null) properties.setProperty("password", password);
            if (io.github.rivomesh.cdc.OracleSinkProfile.DRIVER.equals(driver)) {
                url = OracleJdbcAddress.forDriver(url);
                properties.putIfAbsent("oracle.net.CONNECT_TIMEOUT", "5000");
            }
            if (io.github.rivomesh.cdc.SqlServerSinkProfile.DRIVER.equals(driver)) {
                properties.putIfAbsent("loginTimeout", "5");
                properties.putIfAbsent("socketTimeout", "30000");
            }
            if (io.github.rivomesh.cdc.Db2Profile.DRIVER.equals(driver)) {
                properties.putIfAbsent("loginTimeout", "5");
                properties.putIfAbsent("blockingReadConnectionTimeout", "12");
                properties.putIfAbsent("sslClientHostnameValidation", "BASIC");
                properties.setProperty("connectionCloseWithInFlightTransaction",
                        Integer.toString(com.ibm.db2.jcc.DB2BaseDataSource.CONNECTION_CLOSE_WITH_ROLLBACK));
            }
            Connection c;
            long deadline=System.nanoTime()+java.util.concurrent.TimeUnit.SECONDS.toNanos(8);
            while(true)try{c=instance.connect(url,properties);break;}
            catch(SQLException e){
                if (e.getErrorCode() == 18456 && io.github.rivomesh.cdc.SqlServerSinkProfile.DRIVER.equals(driver)
                        && sqlServerDatabaseRetry(instance, url, properties))
                    throw new SQLTransientConnectionException("SQLSERVER_DATABASE_CONNECTION_RETRY", "08006", e);
                if(!localAutomaticServer(driver,url)||!automaticServerTransition(e)||System.nanoTime()-deadline>=0)throw e;
                try{Thread.sleep(150);}catch(InterruptedException interrupted){Thread.currentThread().interrupt();throw new SQLTransientConnectionException("JDBC_CONNECT_INTERRUPTED","08001",interrupted);}
            }
            if(c==null)throw new SQLException("DRIVER_URL_MISMATCH","08001");
            if(driver.equals("org.postgresql.Driver")||driver.equals("io.github.rivomesh.gaussdb.jdbc.Driver"))try{postgresSession(c);}catch(SQLException e){c.close();throw e;}return c;
        }catch(SQLException e){
            if (io.github.rivomesh.cdc.SqlServerSinkProfile.DRIVER.equals(driver)
                    && (e.getErrorCode() == 4060 || e.getErrorCode() == 927 || e.getErrorCode() == 942 || e.getErrorCode() == 945))
                throw new SQLTransientConnectionException("SQLSERVER_DATABASE_CONNECTION_RETRY", "08006", e);
            // GBase 8s rejects SQL connections while restart passes through quiescent mode.
            if ("com.gbasedbt.jdbc.Driver".equals(driver) && e.getErrorCode() == -27002)
                throw new SQLTransientConnectionException("GBASE8S_QUIESCENT_RETRY","08006",e);
            throw e;
        }catch(LinkageError error){
            throw incompatibleDriver(error);
        }catch(InvocationTargetException failure){
            if(failure.getCause() instanceof LinkageError error)throw incompatibleDriver(error);
            throw new DriverFailure("JDBC_DRIVER_UNAVAILABLE",failure);
        }catch(Exception e){
            throw new DriverFailure("JDBC_DRIVER_UNAVAILABLE",e);
        }
    }

    public static boolean maskedSqlServerLogin(String driver,Throwable failure) {
        if (!io.github.rivomesh.cdc.SqlServerSinkProfile.DRIVER.equals(driver)) return false;
        SQLException databaseError = Sql.sqlCause(failure);
        return databaseError != null && databaseError.getErrorCode() == 18456;
    }

    public static boolean retrySqlServerDatabase(String driver,String url,String username,String password) {
        try {
            Driver instance = Class.forName(driver).asSubclass(Driver.class).getDeclaredConstructor().newInstance();
            Properties credentials = new Properties();
            if (username != null) credentials.setProperty("user", username);
            if (password != null) credentials.setProperty("password", password);
            credentials.setProperty("loginTimeout", "5");
            credentials.setProperty("socketTimeout", "5000");
            return sqlServerDatabaseRetry(instance, url, credentials);
        } catch (ReflectiveOperationException unavailable) {
            return false;
        }
    }

    private static boolean sqlServerDatabaseRetry(Driver instance,String url,Properties credentials) {
        // The login error can hide the underlying state. Confirm an outage or a recovered
        // database using the same login on master before converting it to a retryable error.
        try {
            for (DriverPropertyInfo property : instance.getPropertyInfo(url, credentials)) {
                if (!"databaseName".equalsIgnoreCase(property.name) || property.value == null
                        || property.value.isBlank() || "master".equalsIgnoreCase(property.value)) continue;
                Properties probe = new Properties();
                probe.putAll(credentials);
                probe.setProperty("databaseName", "master");
                try (Connection c = instance.connect(url, probe); PreparedStatement check = c.prepareStatement("""
                        SELECT CONVERT(varchar(24),DATABASEPROPERTYEX(?,'Status')),HAS_DBACCESS(?)
                        WHERE DB_NAME()='master'
                        """)) {
                    check.setQueryTimeout(5);
                    check.setNString(1, property.value);
                    check.setNString(2, property.value);
                    try (ResultSet result = check.executeQuery()) {
                        if (!result.next()) return false;
                        String state = result.getString(1);
                        return "OFFLINE".equals(state) || "RESTORING".equals(state) || "RECOVERING".equals(state)
                                || "RECOVERY_PENDING".equals(state) || "ONLINE".equals(state) && result.getInt(2) == 1;
                    }
                }
            }
        } catch (SQLException unavailable) {
            // Preserve the original authentication error when the diagnostic connection cannot authenticate.
        }
        return false;
    }

    private static DriverFailure incompatibleDriver(LinkageError failure){
        return new DriverFailure(failure instanceof UnsupportedClassVersionError
                ?"JDBC_DRIVER_JAVA_VERSION_UNSUPPORTED":"JDBC_DRIVER_LINKAGE_INVALID",failure);
    }
    public static boolean localAutomaticServer(String driver,String url){return "org.h2.Driver".equals(driver)&&url!=null&&url.contains(";AUTO_SERVER=TRUE");}
    public static boolean automaticServerTransition(SQLException error){return error.getErrorCode()==90020||error.getErrorCode()==8000||error.getErrorCode()==90067;}
    private static void postgresSession(Connection c)throws SQLException{
        try(Statement st=c.createStatement()){
            st.execute("SET TIME ZONE 'UTC'");boolean emptyIsNull;
            try(ResultSet rs=st.executeQuery("SELECT CAST('' AS varchar) IS NULL")){rs.next();emptyIsNull=rs.getBoolean(1);}
            if(emptyIsNull){
                String options;try(ResultSet rs=st.executeQuery("SHOW behavior_compat_options")){rs.next();options=rs.getString(1);}
                try(PreparedStatement p=c.prepareStatement("SELECT set_config('behavior_compat_options',?,false)")){p.setString(1,(options==null||options.isEmpty()?"":options+",")+"accept_empty_str");try(ResultSet ignored=p.executeQuery()){/* preserve other compatibility options */}}
                try(ResultSet rs=st.executeQuery("SELECT CAST('' AS varchar) IS NULL")){rs.next();if(rs.getBoolean(1))throw new SQLException("TARGET_EMPTY_STRING_SEMANTICS_UNSUPPORTED","0A000");}
            }
        }
    }
}
