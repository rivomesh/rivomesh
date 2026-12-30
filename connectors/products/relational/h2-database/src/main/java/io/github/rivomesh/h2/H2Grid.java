package io.github.rivomesh.h2;

import io.github.rivomesh.JdbcGridPlan;
import io.github.rivomesh.api.WorkspaceExtension;
import io.github.rivomesh.api.RestrictedJdbcQueryProvider;
import io.github.rivomesh.api.JdbcWorkspaceWriteProvider.Identity;
import io.github.rivomesh.cdc.Codec;
import java.sql.*;
import java.util.*;
import java.util.regex.Pattern;

/** Only ordinary persistent tables with a single integer key and complete JDBC provenance. */
public final class H2Grid implements WorkspaceExtension.Lineage {
    private static final String ID="(?:[a-zA-Z_][a-zA-Z0-9_]{0,62}|\"[A-Z_][A-Z0-9_]{0,62}\")";
    private static final Pattern QUERY=Pattern.compile("\\s*(?i:select)\\s+(\\*|"+ID+"(?:\\s*,\\s*"+ID+
            "){0,63})\\s+(?i:from)\\s+("+ID+")\\.("+ID+")(?:\\s+(?i:limit)\\s+[0-9]{1,9})?\\s*;?\\s*");

    @Override public Descriptor descriptor(){
        return new Descriptor(H2Connection.PRODUCT,"result.origin",1,View.TABLE,Set.of(Action.QUERY),500);
    }
    static String quoted(String name){
        if(!name.matches("[A-Za-z_][A-Za-z0-9_]{0,62}"))throw new IllegalArgumentException("INVALID_IDENTIFIER");
        return "\""+name.toUpperCase(Locale.ROOT)+"\"";
    }

    public static final class Plan extends JdbcGridPlan {
        @Override public Descriptor descriptor(){
            return new Descriptor(H2Connection.PRODUCT,"change.plan",1,View.TABLE,Set.of(Action.INSERT,Action.UPDATE,Action.DELETE),16);
        }
        @Override protected String quote(String name){return quoted(name);}
        @Override protected String predicate(String name,int type) {
            return !character(type)?quote(name)+" = ?":"STRINGTOUTF8(CAST("+quote(name)+" AS VARCHAR)) = STRINGTOUTF8(CAST(? AS VARCHAR))";
        }
    }

    record Source(String key,Map<String,Integer> fields,Identity identity) {}

    static Source describe(Connection db,String schema,String table)throws SQLException{
        H2Connection.requireEngine(db);
        String sql="""
            SELECT C.COLUMN_NAME,C.DATA_TYPE,K.COLUMN_NAME,
                   DB_OBJECT_ID('TABLE',T.TABLE_SCHEMA,T.TABLE_NAME),
                   DB_OBJECT_SQL('TABLE',T.TABLE_SCHEMA,T.TABLE_NAME),
                   EXISTS(SELECT 1 FROM INFORMATION_SCHEMA.USERS WHERE USER_NAME=CURRENT_USER AND IS_ADMIN)
                   OR EXISTS(SELECT 1 FROM INFORMATION_SCHEMA.TABLE_PRIVILEGES R WHERE R.GRANTEE=CURRENT_USER
                     AND R.TABLE_SCHEMA=T.TABLE_SCHEMA AND R.TABLE_NAME=T.TABLE_NAME
                     AND R.PRIVILEGE_TYPE IN ('INSERT','UPDATE','DELETE')),
                   C.IS_IDENTITY,C.IS_GENERATED,C.COLUMN_DEFAULT,C.COLUMN_ON_UPDATE,C.DOMAIN_NAME
            FROM INFORMATION_SCHEMA.TABLES T
            JOIN INFORMATION_SCHEMA.COLUMNS C USING(TABLE_CATALOG,TABLE_SCHEMA,TABLE_NAME)
            JOIN INFORMATION_SCHEMA.TABLE_CONSTRAINTS P ON P.TABLE_SCHEMA=T.TABLE_SCHEMA AND P.TABLE_NAME=T.TABLE_NAME
            JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE K ON K.CONSTRAINT_SCHEMA=P.CONSTRAINT_SCHEMA
                 AND K.CONSTRAINT_NAME=P.CONSTRAINT_NAME
            WHERE T.TABLE_TYPE='BASE TABLE' AND T.STORAGE_TYPE='CACHED' AND T.TABLE_SCHEMA=? AND T.TABLE_NAME=?
              AND P.CONSTRAINT_TYPE='PRIMARY KEY'
              AND NOT EXISTS(SELECT 1 FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS X
                    WHERE X.TABLE_SCHEMA=T.TABLE_SCHEMA AND X.TABLE_NAME=T.TABLE_NAME AND X.CONSTRAINT_TYPE<>'PRIMARY KEY')
              AND NOT EXISTS(SELECT 1 FROM INFORMATION_SCHEMA.INDEXES X
                    WHERE X.TABLE_SCHEMA=T.TABLE_SCHEMA AND X.TABLE_NAME=T.TABLE_NAME AND X.INDEX_TYPE_NAME<>'PRIMARY KEY')
              AND NOT EXISTS(SELECT 1 FROM INFORMATION_SCHEMA.TRIGGERS X
                    WHERE X.EVENT_OBJECT_SCHEMA=T.TABLE_SCHEMA AND X.EVENT_OBJECT_TABLE=T.TABLE_NAME)
            ORDER BY C.ORDINAL_POSITION FETCH FIRST 65 ROWS ONLY
            """;
        var fields=new LinkedHashMap<String,Integer>();
        String key=null;
        Identity identity=null;
        try(var st=db.prepareStatement(sql)){
            st.setQueryTimeout(4);
            st.setString(1,schema);
            st.setString(2,table);
            try(var rows=st.executeQuery()){
                while(rows.next()){
                    String name=rows.getString(1);
                    int type=switch(rows.getString(2)){
                        case "BIGINT" -> Types.BIGINT;
                        case "INTEGER" -> Types.INTEGER;
                        case "SMALLINT" -> Types.SMALLINT;
                        case "NUMERIC" -> Types.NUMERIC;
                        case "BOOLEAN" -> Types.BOOLEAN;
                        case "CHARACTER" -> Types.CHAR;
                        case "DATE" -> Types.DATE;
                        case "TIME" -> Types.TIME;
                        case "TIMESTAMP" -> Types.TIMESTAMP;
                        case "REAL" -> Types.REAL;
                        case "DOUBLE PRECISION" -> Types.DOUBLE;
                        case "CHARACTER VARYING" -> Types.VARCHAR;
                        default -> Types.OTHER;
                    };
                    if(type==Types.OTHER || !name.matches("[A-Z_][A-Z0-9_]{0,62}") || fields.put(name,type)!=null
                            || fields.size()>64 || !"NO".equals(rows.getString(7)) || !"NEVER".equals(rows.getString(8))
                            || rows.getObject(9)!=null || rows.getObject(10)!=null || rows.getObject(11)!=null)return null;
                    if(key==null){
                        key=rows.getString(3);
                        if(rows.getBoolean(6) && rows.getString(4)!=null && rows.getString(5)!=null)
                            identity=new Identity(H2Connection.identity(db),rows.getString(4),key,Codec.sha256(rows.getString(5)));
                    }
                }
            }
        }
        return key!=null && io.github.rivomesh.GridScalar.key(fields.get(key))?new Source(key,fields,identity):null;
    }

    private static Origin denied(){return new Origin(null,null,null,List.of(),"UNVERIFIED_RESULT");}
    @Override public Origin inspectRestricted(Connection db,RestrictedJdbcQueryProvider.Select select,String sql)throws SQLException{
        if(!select.predicates().isEmpty() || select.columns().stream().anyMatch(c->c.redacted()))return denied();
        String columns=String.join(",",select.columns().stream().map(c->quoted(c.name())).toList());
        try(var st=db.prepareStatement("SELECT "+columns+" FROM "+quoted(select.schema())+"."+quoted(select.table())+" WHERE FALSE")){
            var origin=inspect(db,st.getMetaData(),sql);
            if(origin.denial()!=null)return origin;
            // Bounded queries expose normalized names, native queries retain JDBC labels.
            var labels=origin.columns().stream().map(c->new Column(c.ordinal(),c.name().toLowerCase(Locale.ROOT),
                    c.jdbcType(),c.key(),c.writable())).toList();
            String database=H2Connection.address(db.getMetaData().getURL()).getRawPath().substring(1);
            return new Origin(database,origin.schema(),origin.table(),labels,null,origin.identity());
        }
    }
    @Override public Origin inspect(Connection db,ResultSetMetaData meta,String sql)throws SQLException{
        if(sql==null || sql.length()>8192)return denied();
        var m=QUERY.matcher(sql);
        if(!m.matches())return denied();
        String schema=m.group(2).replace("\"","").toUpperCase(Locale.ROOT);
        String table=m.group(3).replace("\"","").toUpperCase(Locale.ROOT);
        var source=describe(db,schema,table);
        if(source==null)return io.github.rivomesh.GridScalar.explain(meta,
                t->t==Types.DECIMAL||io.github.rivomesh.GridScalar.supported(t));
        if(source.fields.size()!=meta.getColumnCount())return denied();
        var names=m.group(1).equals("*")?List.copyOf(source.fields.keySet()):
                List.of(m.group(1).replace("\"","").toUpperCase(Locale.ROOT).split("\\s*,\\s*"));
        if(names.size()!=meta.getColumnCount() || !new HashSet<>(names).equals(source.fields.keySet()))return denied();
        var columns=new ArrayList<Column>();
        for(int i=1;i<=names.size();i++){
            String name=names.get(i-1);
            if(!schema.equals(meta.getSchemaName(i)) || !table.equals(meta.getTableName(i))
                    || !name.equals(meta.getColumnLabel(i)) || !name.equals(meta.getColumnName(i))
                    || (meta.getColumnType(i)==Types.DECIMAL?Types.NUMERIC:meta.getColumnType(i))!=source.fields.get(name))return denied();
            boolean key=name.equals(source.key);
            columns.add(new Column(i-1,name,source.fields.get(name),key,!key));
        }
        return new Origin(db.getCatalog(),schema.toLowerCase(Locale.ROOT),table.toLowerCase(Locale.ROOT),columns,null,source.identity);
    }

    public static final class PlanEstimate implements WorkspaceExtension.Estimate {
        @Override public String estimate(String sql) {
            if (sql==null || sql.length()>8192 || !QUERY.matcher(sql).matches()) return null;
            return "EXPLAIN "+sql.strip().replaceFirst(";$","");
        }
        @Override public Descriptor descriptor() {
            return new Descriptor(H2Connection.PRODUCT,"query.estimate",1,View.TABLE,java.util.Set.of(Action.QUERY),200);
        }
    }
}
