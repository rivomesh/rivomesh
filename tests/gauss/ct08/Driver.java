// Compiled only into the isolated CT-08 process. Never packaged or placed on the regular test classpath.
package io.github.rivomesh.gaussdb.jdbc;

import java.lang.reflect.*;
import java.sql.*;
import java.util.*;
import java.util.logging.Logger;
import java.util.concurrent.atomic.AtomicInteger;
import io.github.rivomesh.cdc.Codec;

/** In-memory source catalog and read-only SQL slot. PostgreSQL, journal and control plane are real. */
public final class Driver implements java.sql.Driver {
    public static final AtomicInteger ddlReads=new AtomicInteger(),rowReads=new AtomicInteger();
    public static volatile String field="tenant_no";

    public boolean acceptsURL(String url) { return url!=null && url.endsWith("://ct08.invalid:5432/sales_db"); }
    public Connection connect(String url,Properties properties) throws SQLException {
        if (!acceptsURL(url)) throw new SQLException("Unexpected CT-08 source endpoint");
        return proxy(Connection.class,(obj,m,args)->switch(m.getName()){
            case "createStatement" -> proxy(Statement.class,(q,method,params)->switch(method.getName()){
                case "execute" -> false;
                case "executeQuery" -> catalog((String)params[0]);
                case "setQueryTimeout","close" -> null;
                default -> throw new AssertionError(method);
            });
            case "prepareStatement" -> statement((String)args[0]);
            case "close","rollback","setAutoCommit" -> null;
            default -> throw new AssertionError(m);
        });
    }

    private static ResultSet catalog(String sql) {
        if (sql.contains("varchar) IS NULL")) return rows(new Object[]{false});
        if (sql.contains("pg_catalog.version()"))
            return rows(new Object[]{"(GaussDB Kernel 505.2.1.SPC0800 build 1234abcd)","sales_db","f","logical","UTF8","B","UTF8"});
        if (sql.contains("pgxc_node")) return rows(new Object[]{true});
        if (sql.contains("pg_control_system()")) return rows(new Object[]{"123","1","42"});
        throw new AssertionError(sql);
    }

    private static PreparedStatement statement(String sql) {
        Map<Integer,Object> values=new HashMap<>();
        return proxy(PreparedStatement.class,(obj,m,args)->switch(m.getName()){
            case "setString","setLong","setInt" -> {values.put((int)args[0],args[1]);yield null;}
            case "setQueryTimeout","setFetchSize","close" -> null;
            case "executeQuery" -> {
                if (sql.contains("pg_try_advisory_lock")) yield rows(new Object[]{true});
                if (!"orders_slot".equals(values.get(1))) throw new AssertionError("Unexpected slot");
                if (sql.contains("pg_get_replication_slots"))
                    yield rows(new Object[]{"mppdb_decoding","logical","42",false,"0/8","0/10","0",false});
                if (!sql.contains("pg_logical_slot_peek_changes")) throw new AssertionError(sql);
                var begin=new Object[]{"0/20","5","BEGIN 5"};
                var commit=new Object[]{"0/30","5","COMMIT 5 CSN 101"};
                if (sql.contains("'enable-ddl-decoding','false'")) {
                    rowReads.incrementAndGet();
                    yield rows(begin,commit);
                }
                ddlReads.incrementAndGet();
                yield rows(begin,new Object[]{"0/21","5",Codec.encode(Map.of("TDDL",
                        "ALTER TABLE sales.orders ADD COLUMN "+field+" pg_catalog.\"varchar\"(32)"))},commit);
            }
            default -> throw new AssertionError(m);
        });
    }
    private static ResultSet rows(Object[]... values) {
        return proxy(ResultSet.class, new InvocationHandler() {
            int index = -1;
            boolean wasNull;

            @Override public Object invoke(Object instance, java.lang.reflect.Method method, Object[] args) {
                return switch (method.getName()) {
                    case "next" -> ++index < values.length;
                    case "close" -> null;
                    case "wasNull" -> wasNull;
                    case "getString", "getBoolean" -> {
                        Object value = values[index][(int) args[0] - 1];
                        wasNull = value == null;
                        yield method.getName().equals("getBoolean") ? Boolean.TRUE.equals(value) : (String) value;
                    }
                    default -> throw new AssertionError(method.getName());
                };
            }
        });
    }

    private static <T> T proxy(Class<T> type, InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, handler));
    }
    public DriverPropertyInfo[] getPropertyInfo(String url,Properties p){return new DriverPropertyInfo[0];}
    public int getMajorVersion(){return 1;}
    public int getMinorVersion(){return 0;}
    public boolean jdbcCompliant(){return false;}
    public Logger getParentLogger(){return Logger.getGlobal();}
}
