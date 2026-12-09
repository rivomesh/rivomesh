package com.sap.db.jdbc;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.DriverPropertyInfo;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Properties;
import java.util.logging.Logger;

/** Test-only JDBC facade. Actual HANA driver behavior requires a native server. */
public final class Driver implements java.sql.Driver {
    public static final String URL = "jdbc:h2:mem:hana_fixture;DB_CLOSE_DELAY=-1";
    public static int readOnlySnapshots;

    @Override public Connection connect(String url, Properties properties) throws SQLException {
        if (!acceptsURL(url)) return null;
        var delegate = new org.h2.Driver().connect(URL, new Properties());
        return wrap(Connection.class, (method, args) -> switch (method.getName()) {
            case "getMetaData" -> {
                var metadata = delegate.getMetaData();
                yield wrap(DatabaseMetaData.class, (call, values) -> switch (call.getName()) {
                    case "getDatabaseProductName" -> "HDB";
                    case "getDatabaseProductVersion" -> "2.00.080";
                    default -> invoke(metadata, call, values);
                });
            }
            case "createStatement" -> {
                var statement = (Statement) invoke(delegate, method, args);
                yield wrap(Statement.class, (call, values) -> {
                    if (call.getName().equals("execute") && "SET TRANSACTION READ ONLY".equals(values[0])) {
                        if (delegate.getAutoCommit() || delegate.getTransactionIsolation() != Connection.TRANSACTION_SERIALIZABLE)
                            throw new SQLException("Fixture requires a serializable snapshot before setting READ ONLY");
                        readOnlySnapshots++;
                        return false;
                    }
                    return invoke(statement, call, values);
                });
            }
            case "prepareStatement" -> {
                if (!"SET TRANSACTION READ ONLY".equals(args[0])) yield invoke(delegate, method, args);
                if (delegate.getAutoCommit()) throw new SQLException("Fixture catalog read must run in a transaction");
                yield delegate.prepareStatement("SELECT 1");
            }
            default -> invoke(delegate, method, args);
        });
    }

    private interface Call { Object apply(Method method, Object[] args) throws Throwable; }

    private static <T> T wrap(Class<T> type, Call call) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type},
                (proxy, method, args) -> call.apply(method, args)));
    }

    private static Object invoke(Object delegate, Method method, Object[] args) throws Throwable {
        try {
            return method.invoke(delegate, args);
        } catch (InvocationTargetException failure) {
            throw failure.getCause();
        }
    }

    @Override public boolean acceptsURL(String url) { return url != null && url.startsWith("jdbc:sap://"); }
    @Override public DriverPropertyInfo[] getPropertyInfo(String url, Properties properties) { return new DriverPropertyInfo[0]; }
    @Override public int getMajorVersion() { return 2; }
    @Override public int getMinorVersion() { return 0; }
    @Override public boolean jdbcCompliant() { return false; }
    @Override public Logger getParentLogger() { return Logger.getGlobal(); }
}
