package io.github.rivomesh.h2;

import io.github.rivomesh.api.RestrictedJdbcQueryProvider;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import java.util.stream.Stream;

/** Saved TCP login only. Compile the host's typed projection, never the supplied SQL. */
public final class H2RestrictedQuery implements RestrictedJdbcQueryProvider, RestrictedJdbcQueryProvider.Dialect {
    private static final String TABLES = """
            FROM INFORMATION_SCHEMA.TABLES T
            WHERE T.TABLE_TYPE='BASE TABLE' AND T.TABLE_SCHEMA<>'INFORMATION_SCHEMA'
              AND (EXISTS (SELECT 1 FROM INFORMATION_SCHEMA.USERS WHERE USER_NAME=CURRENT_USER AND IS_ADMIN)
                OR EXISTS (SELECT 1 FROM INFORMATION_SCHEMA.TABLE_PRIVILEGES R WHERE R.GRANTEE=CURRENT_USER
                    AND R.TABLE_SCHEMA=T.TABLE_SCHEMA AND R.TABLE_NAME=T.TABLE_NAME AND R.PRIVILEGE_TYPE='SELECT'))
              AND NOT EXISTS (SELECT 1 FROM INFORMATION_SCHEMA.TRIGGERS G
                 WHERE G.EVENT_OBJECT_SCHEMA=T.TABLE_SCHEMA AND G.EVENT_OBJECT_TABLE=T.TABLE_NAME)
            """;
    @Override public String product() { return H2Connection.PRODUCT; }
    @Override public boolean connectionRolesOnly() { return true; }
    @Override public boolean supportsIndependentProfile() { return false; }
    @Override public boolean supportsSavedQueries() { return true; }
    @Override public Dialect dialect() { return this; }
    @Override public boolean queryTimedOut(SQLException error) { return error.getErrorCode()==57014; }
    @Override public Address address(String url) {
        var uri=H2Connection.address(url);
        return new Address(uri.getHost(),uri.getPort()<0?9092:uri.getPort(),uri.getRawPath().substring(1),"disable");
    }
    @Override public Connection open(Endpoint endpoint) throws SQLException {
        var url=H2Connection.PREFIX+endpoint.host()+":"+endpoint.port()+"/"+endpoint.database();
        H2Connection.validate(url);
        var props=new Properties();
        props.setProperty("user",endpoint.login());
        props.setProperty("password",endpoint.credential());
        props.setProperty("IFEXISTS","TRUE");
        props.setProperty("QUERY_TIMEOUT",Integer.toString(RestrictedJdbcQueryProvider.queryTimeoutSeconds()*1000));
        var connection=new org.h2.Driver().connect(url,props);
        try {
            H2Connection.requireEngine(connection);
            if (!endpoint.database().equalsIgnoreCase(connection.getCatalog())) throw new SQLException("H2_CATALOG_MISMATCH");
            return connection;
        } catch (SQLException | RuntimeException failure) {
            connection.close();
            throw failure;
        }
    }
    private static String lower(String name) { return name.toLowerCase(Locale.ROOT); }
    private static String upper(String name) { return name.toUpperCase(Locale.ROOT); }
    private static boolean visible(String name) {
        return name.matches("[A-Z_][A-Z_0-9]{0,62}");
    }
    @Override public List<String> querySchemas(Connection c) throws SQLException {
        var result=new ArrayList<String>();
        try (var s=c.prepareStatement("SELECT DISTINCT TABLE_SCHEMA "+TABLES+" ORDER BY 1 LIMIT 256");
             var rows=s.executeQuery()) {
            while (rows.next()) if (visible(rows.getString(1))) result.add(lower(rows.getString(1)));
        }
        return List.copyOf(result);
    }
    @Override public List<QueryTable> queryTables(Connection c,String schema) throws SQLException {
        return queryTables(c,schema,null);
    }
    @Override public List<QueryTable> queryTables(Connection c,String schema,String table) throws SQLException {
        if (!RestrictedJdbcQueryProvider.catalogIdentifier(schema)) return List.of();
        var grouped=new LinkedHashMap<String,List<Column>>();
        String sql="SELECT C.TABLE_NAME,C.COLUMN_NAME,C.DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS C JOIN (SELECT T.TABLE_SCHEMA,T.TABLE_NAME "
                +TABLES+" AND T.TABLE_SCHEMA=?"+(table==null?"":" AND T.TABLE_NAME=?")+
                ") V ON C.TABLE_SCHEMA=V.TABLE_SCHEMA AND C.TABLE_NAME=V.TABLE_NAME WHERE C.IS_GENERATED='NEVER' "+
                "ORDER BY C.TABLE_NAME,C.ORDINAL_POSITION LIMIT 4096";
        try (var s=c.prepareStatement(sql)) {
            s.setString(1,upper(schema));
            if (table!=null) s.setString(2,upper(table));
            try (var rows=s.executeQuery()) {
                while (rows.next()) {
                    String name=rows.getString(1),column=rows.getString(2);
                    if (!visible(name)||!visible(column)) continue;
                    var type=switch(rows.getString(3)) {
                        case "BIGINT" -> Type.BIGINT;
                        case "INTEGER" -> Type.INTEGER;
                        case "BOOLEAN" -> Type.BOOLEAN;
                        case "CHARACTER VARYING" -> Type.TEXT;
                        default -> null;
                    };
                    if (type!=null) grouped.computeIfAbsent(lower(name),k->new ArrayList<>())
                            .add(new Column(lower(column),type,false));
                }
            }
        }
        return grouped.entrySet().stream().map(e->new QueryTable(schema,e.getKey(),List.copyOf(e.getValue()))).toList();
    }
    private static String quote(String name) { return "\""+upper(name)+"\""; }
    @Override public String compile(Select select) {
        var columns=select.columns().stream().map(col->{
            String ref="q."+quote(col.name());
            if (col.redacted()) return "NULL";
            return col.type()==Type.TEXT?"LEFT("+ref+","+(select.textCodePoints()+1)+")":"CAST("+ref+" AS VARCHAR)";
        }).toList();
        var filters=select.predicates().stream().map(col->"q."+quote(col.name())+"=?").toList();
        return "SELECT "+String.join(",",columns)+" FROM "+quote(select.schema())+"."+quote(select.table())+
                " q"+(filters.isEmpty()?"":" WHERE "+String.join(" AND ",filters))+" FETCH FIRST ? ROWS ONLY";
    }
    @Override public boolean secure(Connection c,StatementUse statements,String database,String login,Select select)
            throws SQLException {
        if (!database.equalsIgnoreCase(c.getCatalog()) || !login.equalsIgnoreCase(c.getMetaData().getUserName())) return false;
        var tables=queryTables(c,select.schema(),select.table());
        return tables.size()==1 && Stream.concat(select.columns().stream(),select.predicates().stream())
                .allMatch(tables.getFirst().columns()::contains);
    }
}
