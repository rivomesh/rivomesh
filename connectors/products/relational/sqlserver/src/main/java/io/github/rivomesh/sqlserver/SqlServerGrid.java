package io.github.rivomesh.sqlserver;

import io.github.rivomesh.api.WorkspaceExtension;
import io.github.rivomesh.api.RestrictedJdbcQueryProvider;
import io.github.rivomesh.api.JdbcWorkspaceWriteProvider.Identity;
import io.github.rivomesh.cdc.Codec;
import java.sql.*;
import java.util.*;
import java.util.regex.Pattern;

/** Only unambiguous, fully qualified single-table projections. */
public final class SqlServerGrid implements WorkspaceExtension.Lineage {
    private static final String ID="(?:[a-z_][a-z0-9_]{0,62}|\\[[a-z_][a-z0-9_]{0,62}\\])";
    private static final Pattern QUERY=Pattern.compile("\\s*select\\s+(?:top\\s*\\(\\d{1,9}\\)\\s+)?(\\*|"+ID+
            "(?:\\s*,\\s*"+ID+"){0,63})\\s+from\\s+("+ID+")\\.("+ID+")\\s*;?\\s*",Pattern.CASE_INSENSITIVE);

    @Override public Descriptor descriptor(){
        return new Descriptor("SQLSERVER","result.origin",1,View.TABLE,Set.of(Action.QUERY),500);
    }
    static String quote(String name){
        if(!name.matches("[a-zA-Z_][a-zA-Z0-9_]{0,62}"))throw new IllegalArgumentException("INVALID_IDENTIFIER");
        return "["+name+"]";
    }
    static String target(String schema,String name){return quote(schema)+"."+quote(name);}
    record Field(String type,int precision,int scale,int bytes) {
        int jdbc() {
            return switch(type) {
                case "bigint" -> Types.BIGINT;
                case "int","tinyint" -> Types.INTEGER;
                case "smallint" -> Types.SMALLINT;
                case "decimal","numeric" -> Types.NUMERIC;
                case "nvarchar","nchar" -> Types.NVARCHAR;
                case "varchar" -> Types.VARCHAR;
                case "char" -> Types.CHAR;
                case "bit" -> Types.BOOLEAN;
                case "date" -> Types.DATE;
                case "time" -> Types.TIME;
                case "datetime","datetime2","smalldatetime" -> Types.TIMESTAMP;
                default -> Types.OTHER;
            };
        }
    }
    record Source(String key,Map<String,Field> fields,Identity identity) {}

    static Source describe(Connection db,String schema,String table) throws SQLException {
        String sql="""
            SELECT DB_ID(),t.object_id,p.partition_id,c.name,TYPE_NAME(c.system_type_id),
                   c.precision,c.scale,c.max_length,i.key_ordinal,c.is_nullable,c.collation_name,
                   c.is_identity,c.is_computed,c.is_hidden,c.is_masked,c.encryption_type,c.generated_always_type,
                   HAS_PERMS_BY_NAME(QUOTENAME(s.name)+'.'+QUOTENAME(t.name),'OBJECT','VIEW DEFINITION'),
                   CONVERT(nvarchar(64),t.modify_date,126),@@SERVERNAME,c.user_type_id,c.system_type_id,
                   HAS_PERMS_BY_NAME(QUOTENAME(s.name)+'.'+QUOTENAME(t.name),'OBJECT','INSERT'),
                   HAS_PERMS_BY_NAME(QUOTENAME(s.name)+'.'+QUOTENAME(t.name),'OBJECT','UPDATE'),
                   HAS_PERMS_BY_NAME(QUOTENAME(s.name)+'.'+QUOTENAME(t.name),'OBJECT','DELETE')
            FROM sys.tables t JOIN sys.schemas s ON s.schema_id=t.schema_id
            JOIN sys.columns c ON c.object_id=t.object_id
            JOIN sys.indexes pk ON pk.object_id=t.object_id AND pk.is_primary_key=1 AND pk.is_disabled=0
            JOIN sys.partitions p ON p.object_id=t.object_id AND p.index_id=pk.index_id
            LEFT JOIN sys.index_columns i ON i.object_id=t.object_id AND i.index_id=pk.index_id AND i.column_id=c.column_id
            WHERE s.name=? AND t.name=? AND t.is_ms_shipped=0 AND t.is_memory_optimized=0 AND t.temporal_type=0
              AND t.is_external=0 AND t.is_node=0 AND t.is_edge=0 AND t.ledger_type=0
              AND NOT EXISTS (SELECT 1 FROM sys.triggers g WHERE g.parent_id=t.object_id AND g.is_disabled=0)
              AND NOT EXISTS (SELECT 1 FROM sys.security_predicates r WHERE r.target_object_id=t.object_id)
              AND NOT EXISTS (SELECT 1 FROM sys.foreign_keys f WHERE f.parent_object_id=t.object_id OR f.referenced_object_id=t.object_id)
            ORDER BY c.column_id
            """;
        var fields=new LinkedHashMap<String,Field>();
        String key=null,oid=null,storage=null;
        boolean visible=true;
        var shape=new StringBuilder();
        try(var st=db.prepareStatement(sql)){
            st.setQueryTimeout(4);
            st.setString(1,schema);
            st.setString(2,table);
            try(var rs=st.executeQuery()){
                while(rs.next()){
                    String name=rs.getString(4);
                    quote(name);
                    Field field=new Field(rs.getString(5),rs.getInt(6),rs.getInt(7),rs.getInt(8));
                    if(fields.put(name,field)!=null || fields.size()>64 ||
                       field.jdbc()==Types.OTHER
                       || rs.getBoolean(12)||rs.getBoolean(13)||rs.getBoolean(14)||rs.getBoolean(15)
                       || rs.getObject(16)!=null || rs.getInt(17)!=0 || rs.getInt(21)!=rs.getInt(22))return null;
                    if(rs.getInt(9)>0){
                        if(key!=null || rs.getInt(9)!=1 || !io.github.rivomesh.GridScalar.key(field.jdbc()))return null;
                        key=name;
                    }
                    visible &= rs.getInt(18)==1 && (rs.getInt(23)==1 || rs.getInt(24)==1 || rs.getInt(25)==1);
                    oid=rs.getString(2);
                    storage=rs.getString(3);
                    for(int n=1;n<=25;n++)shape.append(rs.getString(n)).append('\u0000');
                }
            }
        }
        if(key==null)return null;
        return new Source(key,fields,visible?new Identity(db.getCatalog(),oid,storage,Codec.sha256(shape.toString())):null);
    }

    private static Origin denied(){return new Origin(null,null,null,List.of(),"UNVERIFIED_RESULT");}
    @Override public Origin inspectRestricted(Connection db,RestrictedJdbcQueryProvider.Select select,String sql)throws SQLException{
        if(!select.predicates().isEmpty() || select.columns().stream().anyMatch(c->c.redacted()))return denied();
        String columns=String.join(",",select.columns().stream().map(c->quote(c.name())).toList());
        try(var st=db.createStatement()){
            st.setQueryTimeout(3);
            try(var rows=st.executeQuery("SELECT TOP (0) "+columns+" FROM "+target(select.schema(),select.table()))){
                return inspect(db,rows.getMetaData(),sql);
            }
        }
    }

    @Override public Origin inspect(Connection db,ResultSetMetaData meta,String sql)throws SQLException{
        if(sql==null || sql.length()>8192)return denied();
        var m=QUERY.matcher(sql.replaceAll("\\s+$",""));
        if(!m.matches())return denied();
        String schema=m.group(2).replace("[","").replace("]","");
        String table=m.group(3).replace("[","").replace("]","");
        var source=describe(db,schema,table);
        if(source==null){
            for(int i=1;i<=meta.getColumnCount();i++){
                String type=meta.getColumnTypeName(i);
                if(type!=null && new Field(type.toLowerCase(Locale.ROOT),0,0,0).jdbc()==Types.OTHER)
                    return io.github.rivomesh.GridScalar.unsupported(meta,i);
            }
            return new Origin(null,null,null,List.of(),"UNSUPPORTED_TABLE");
        }
        if(source.fields.size()!=meta.getColumnCount())return denied();
        var names=m.group(1).equals("*")?List.copyOf(source.fields.keySet()):
                List.of(m.group(1).replace("[","").replace("]","").split("\\s*,\\s*"));
        if(names.size()!=meta.getColumnCount() || !new HashSet<>(names).equals(source.fields.keySet()))return denied();
        var columns=new ArrayList<Column>();
        for(int i=1;i<=names.size();i++){
            String name=names.get(i-1);
            if(!name.equals(meta.getColumnLabel(i)) || !name.equals(meta.getColumnName(i)))return denied();
            boolean key=name.equals(source.key);
            var type=source.fields.get(name).type();
            if(!type.equalsIgnoreCase(meta.getColumnTypeName(i)))return denied();
            // Preserve exact decimals as strings across JSON, including trailing zeros.
            columns.add(new Column(i-1,name,source.fields.get(name).jdbc(),key,!key));
        }
        return new Origin(db.getCatalog(),schema,table,columns,null,source.identity);
    }
}
