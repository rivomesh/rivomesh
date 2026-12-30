package io.github.rivomesh;

import io.github.rivomesh.api.JdbcWorkspaceWriteProvider;
import io.github.rivomesh.api.WorkspaceExtension;
import io.github.rivomesh.cdc.Codec;
import java.sql.*;
import java.util.*;
import java.util.regex.Pattern;

/** MySQL 8.4 InnoDB. Require complete metadata visibility and a signed integer primary key. */
public class MysqlGrid implements WorkspaceExtension.Lineage {
    private static final String NAME = "(?:[a-z_][a-z0-9_]{0,62}|`[a-z_][a-z0-9_]{0,62}`)";
    private static final Pattern SELECT = Pattern.compile("\\s*(?i:select)\\s+(\\*|"+NAME+"(?:\\s*,\\s*"+NAME+
            "){0,63})\\s+(?i:from)\\s+("+NAME+")\\.("+NAME+")(?:\\s+(?i:limit)\\s+[0-9]+)?\\s*;?\\s*");

    String product() { return "MYSQL"; }
    @Override public Descriptor descriptor() {
        return new Descriptor(product(),"result.origin",1,View.TABLE,Set.of(Action.QUERY),500);
    }

    static String quote(String name) {
        if (!name.matches("[a-z_][a-z0-9_]{0,62}")) throw new IllegalArgumentException("INVALID_IDENTIFIER");
        return "`"+name+"`";
    }

    private static Origin denied() { return new Origin(null,null,null,List.of(),"UNVERIFIED_RESULT"); }

    @Override public Origin inspectRestricted(Connection db, io.github.rivomesh.api.RestrictedJdbcQueryProvider.Select select,
                                              String sql) throws SQLException {
        if (!select.predicates().isEmpty() || select.columns().stream().anyMatch(c -> c.redacted())) return denied();
        var target = quote(select.schema())+"."+quote(select.table());
        var fields = String.join(",",select.columns().stream().map(c -> quote(c.name())).toList());
        try (var st=db.createStatement(); var rows=st.executeQuery("SELECT "+fields+" FROM "+target+" LIMIT 0")) {
            return inspect(db,rows.getMetaData(),sql);
        }
    }

    @Override public Origin inspect(Connection db, ResultSetMetaData meta, String sql) throws SQLException {
        if (sql==null || sql.length()>8192) return denied();
        var match=SELECT.matcher(sql);
        if (!match.matches()) return denied();
        String schema=match.group(2).replace("`",""), table=match.group(3).replace("`","");
        var names=Arrays.asList(match.group(1).replace("`","").split("\\s*,\\s*"));
        if (!schema.equals(db.getCatalog()) || meta.getColumnCount()>64) return denied();
        var columns=new ArrayList<Column>();
        var source=describe(db,schema,table);
        if (source==null) return GridScalar.explain(meta,t -> switch(t) {
            case Types.INTEGER, Types.BIGINT, Types.SMALLINT, Types.TINYINT, Types.BIT, Types.NUMERIC,
                 Types.DECIMAL, Types.VARCHAR, Types.LONGVARCHAR, Types.TIME, Types.DATE, Types.TIMESTAMP -> true;
            default -> false;
        });
        if (source.columns.size()!=meta.getColumnCount()) return denied();
        var remaining=new HashSet<>(source.columns.keySet());
        for(int i=1;i<=meta.getColumnCount();i++) {
            String name=meta.getColumnName(i);
            if (!remaining.remove(name) || !table.equals(meta.getTableName(i)) || !schema.equals(meta.getCatalogName(i))
                    || !name.equals(meta.getColumnLabel(i)) || !matches(meta.getColumnType(i),source.columns.get(name))
                    || !names.getFirst().equals("*") && (names.size()!=meta.getColumnCount() || !name.equals(names.get(i-1))))
                return denied();
            boolean key=name.equals(source.key);
            columns.add(new Column(i-1,name,source.columns.get(name),key,!key));
        }
        return new Origin(schema,schema,table,columns,null,source.identity);
    }

    record Source(String key, Map<String,Integer> columns, JdbcWorkspaceWriteProvider.Identity identity) {}

    private static boolean matches(int actual,int expected) {
        return actual==expected || switch(expected) {
            case Types.VARCHAR -> actual==Types.LONGVARCHAR;
            case Types.LONGVARCHAR -> actual==Types.VARCHAR;
            case Types.INTEGER -> actual==Types.TINYINT || actual==Types.SMALLINT || actual==Types.BIT;
            case Types.NUMERIC -> actual==Types.DECIMAL;
            default -> false;
        };
    }

    private int fieldType(String type,String charset) {
        if(signedLong(type))return Types.BIGINT;
        if(type.matches("(tinyint|smallint|mediumint|int)(\\([0-9]+\\))?"))return Types.INTEGER;
        if(type.matches("decimal\\([0-9]+,[0-9]+\\)"))return Types.NUMERIC;
        if(type.matches("(datetime|timestamp)(\\([0-6]\\))?"))return Types.TIMESTAMP;
        if(type.matches("time(\\([0-6]\\))?"))return Types.TIME;
        if("date".equals(type))return Types.DATE;
        if("json".equals(type))return Types.LONGVARCHAR;
        if("utf8mb4".equals(charset) && (type.startsWith("varchar(")
                || Set.of("text","tinytext","mediumtext","longtext").contains(type)))return Types.VARCHAR;
        return Types.OTHER;
    }

    String serverIdentity() { return "@@server_uuid"; }
    String tablesView() { return "innodb_tables"; }
    String foreignView() { return "innodb_foreign"; }
    String versionCheck() { return "VERSION() LIKE '8.4.%'"; }
    boolean signedLong(String type) { return "bigint".equals(type); }
    boolean noDefault(String value) { return value==null; }

    Source describe(Connection db,String schema,String table) throws SQLException {
        if (!schema.equals(db.getCatalog())) return null;
        quote(schema);
        quote(table);
        // Without TRIGGER, an empty information_schema.triggers view proves nothing.
        boolean visible=false,process=false,write=false;
        try(var st=db.createStatement();var grants=st.executeQuery("SHOW GRANTS")) {
            while(grants.next()) {
                var grant=grants.getString(1).split(" ON ",2);
                if(grant.length!=2)continue;
                boolean global=grant[1].startsWith("*.* TO ");
                if(!global && !grant[1].startsWith(quote(schema)+".* TO "))continue;
                boolean all=grant[0].equals("GRANT ALL PRIVILEGES");
                var rights=Arrays.asList(grant[0].substring("GRANT ".length()).split(", "));
                visible |= all || rights.contains("TRIGGER");
                process |= global && (all || rights.contains("PROCESS"));
                write |= all || rights.contains("INSERT") || rights.contains("UPDATE") || rights.contains("DELETE");
            }
        }
        // A logical PK suffices to draft SQL. Only a verified physical identity can authorize a plan.
        boolean executable=visible && process && write;
        String identity=executable ? serverIdentity()+",t.table_id" : "NULL,NULL";
        String physical=executable ? """
                JOIN information_schema.%s t ON t.name=CONCAT(c.table_schema,'/',c.table_name)
                    AND BINARY t.name=BINARY CONCAT(c.table_schema,'/',c.table_name)
                """.formatted(tablesView()) : "";
        String exclusions=executable ? """
                AND NOT EXISTS (SELECT 1 FROM information_schema.triggers g WHERE g.event_object_schema=DATABASE()
                                  AND g.event_object_table=c.table_name)
                AND NOT EXISTS (SELECT 1 FROM information_schema.%s f WHERE f.for_name=t.name OR f.ref_name=t.name)
                """.formatted(foreignView()) : "";
        return columns(db,schema,table,executable,identity,physical,exclusions);
    }

    final Source columns(Connection db,String schema,String table,boolean executable,
                         String identity,String physical,String exclusions) throws SQLException {
        try(var st=db.prepareStatement("""
                SELECT %s,c.column_name,c.column_type,c.column_key,c.is_nullable,c.extra,c.column_default,
                       c.character_set_name,c.collation_name,c.character_maximum_length,pk.index_name
                FROM information_schema.columns c
                JOIN information_schema.tables b ON b.table_schema=c.table_schema AND b.table_name=c.table_name
                    AND BINARY b.table_schema=BINARY c.table_schema
                    AND BINARY b.table_name=BINARY c.table_name
                LEFT JOIN information_schema.statistics pk ON pk.table_schema=c.table_schema AND pk.table_name=c.table_name
                    AND BINARY pk.table_schema=BINARY c.table_schema
                    AND BINARY pk.table_name=BINARY c.table_name AND pk.index_name='PRIMARY'
                    AND pk.column_name=c.column_name
                %s
                WHERE c.table_schema=DATABASE() AND c.table_name=?
                  AND BINARY c.table_schema=BINARY DATABASE() AND BINARY c.table_name=BINARY ?
                  AND b.table_type='BASE TABLE' AND b.engine='InnoDB' AND %s
                  %s
                ORDER BY c.ordinal_position LIMIT 65
                """.formatted(identity,physical,versionCheck(),exclusions))) {
            st.setQueryTimeout(3);
            // Plain predicates allow catalog index lookups. Binary predicates still enforce exact names.
            st.setString(1,table);
            st.setString(2,table);
            return readColumns(st,schema,executable);
        }
    }

    final Source readColumns(PreparedStatement st,String schema,boolean executable) throws SQLException {
        String key=null,server=null,id=null;
        var names=new LinkedHashMap<String,Integer>();
        var shape=new StringBuilder();
        try(var rs=st.executeQuery()){
            while(rs.next()){
                server=rs.getString(1);
                id=rs.getString(2);
                String name=rs.getString(3);
                quote(name);
                String type=rs.getString(4);
                int jdbc=fieldType(type,rs.getString(9));
                if(jdbc==Types.OTHER || names.put(name,jdbc)!=null
                        || !rs.getString(7).isEmpty()
                        || !noDefault(rs.getString(8)) || names.size()>64) return null;
                if("PRIMARY".equals(rs.getString(12))){
                    if(key!=null || !GridScalar.key(jdbc) || !"NO".equals(rs.getString(6))) return null;
                    key=name;
                }
                if(jdbc!=Types.BIGINT)shape.append(type).append(':').append(rs.getString(10)).append(':');
                shape.append(name).append(':').append(rs.getString(5)).append(':').append(rs.getString(6)).append(';');
            }
        }
        if(key==null) return null;
        return new Source(key,Map.copyOf(names),!executable ? null : new JdbcWorkspaceWriteProvider.Identity(
                schema,id,server,Codec.sha256(shape.toString())));
    }

    // A restricted metadata view can hide incoming foreign keys from other databases.
    static boolean globalPrivileges(Connection db, Set<String> required) throws SQLException {
        var missing=new HashSet<>(required);
        try(var st=db.createStatement();var rows=st.executeQuery("SHOW GRANTS")) {
            while(rows.next()){
                String[] grant=rows.getString(1).split(" ON ",2);
                if(grant.length!=2 || !grant[1].startsWith("*.* TO ") || !grant[0].startsWith("GRANT "))continue;
                if(grant[0].equals("GRANT ALL PRIVILEGES"))return true;
                missing.removeAll(Arrays.asList(grant[0].substring(6).split(", ")));
            }
        }
        return missing.isEmpty();
    }

    // Avoid correlated scans of every table's partition statistics on every selected column.
    static boolean unsafeLayout(Connection db,String schema,String table) throws SQLException {
        try(var st=db.prepareStatement("""
                SELECT 1 FROM information_schema.partitions WHERE table_schema=? AND table_name=?
                    AND partition_name IS NOT NULL
                UNION ALL SELECT 1 FROM information_schema.statistics WHERE table_schema=? AND table_name=?
                    AND index_name<>'PRIMARY'
                UNION ALL SELECT 1 FROM information_schema.key_column_usage WHERE table_schema=? AND table_name=?
                    AND referenced_table_name IS NOT NULL
                UNION ALL SELECT 1 FROM information_schema.key_column_usage WHERE referenced_table_schema=?
                    AND referenced_table_name=? LIMIT 1
                """)){
            st.setQueryTimeout(3);
            for(int i=1;i<=8;i+=2){
                st.setString(i,schema);
                st.setString(i+1,table);
            }
            try(var rows=st.executeQuery()){return rows.next();}
        }
    }
}
