package io.github.rivomesh;

import io.github.rivomesh.api.StructuredQueryProvider;
import io.github.rivomesh.api.PublishedAppendFeed;
import io.github.rivomesh.cdc.PublishedAppendSource;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.api.RestrictedJdbcQueryProvider;
import java.sql.*;
import java.util.*;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/** A bounded projection over one saved catalog. No driver accepts free-form member statements. */
public abstract class AnalyticalReader implements StructuredQueryProvider, PublishedAppendFeed {
    private static final Set<String> SYSTEM=Set.of("system","sys","mysql","performance_schema","information_schema","__internal_schema");
    private final String product,prefix,options,fallback;
    private final int port;

    protected AnalyticalReader(String product,String prefix,int port,String options,String fallback){
        this.product=product;
        this.prefix=prefix;
        this.port=port;
        this.options=options;
        this.fallback=fallback;
    }
    @Override public final String product(){return product;}
    @Override public Address address(String url){
        if(url!=null&&options.startsWith("?")&&!url.contains("?"))url+=options;
        if(url!=null&&url.startsWith(prefix)){
            var match=Pattern.compile("([A-Za-z0-9][A-Za-z0-9.-]{0,252})(?::([0-9]{1,5}))?(?:/([a-z_][a-z0-9_]{0,62})?)?"
                    +Pattern.quote(options)).matcher(url.substring(prefix.length()));
            if(match.matches()){
                String database=match.group(3)==null?fallback:match.group(3);
                int selected=match.group(2)==null?port:Integer.parseInt(match.group(2));
                if(selected>0&&selected<=65535&&identifier(database)&&!SYSTEM.contains(database))
                    return new Address(match.group(1),selected,database,"disable");
            }
        }
        throw new IllegalArgumentException("CONNECTION_QUERY_PROFILE_ENDPOINT_UNSUPPORTED");
    }
    protected String url(Endpoint e){return prefix+e.host()+":"+e.port()+"/"+e.database()+options;}
    protected static boolean identifier(String name){return RestrictedJdbcQueryProvider.catalogIdentifier(name);}
    protected static String quote(String name){
        if(!identifier(name))throw new IllegalArgumentException("INVALID_IDENTIFIER");
        return "`"+name+"`";
    }
    protected static Column column(String name,String type){
        if(!identifier(name)||type==null)return null;
        String base=type.toLowerCase(Locale.ROOT).replaceFirst("^nullable\\((.*)\\)$","$1").split("[ (]",2)[0];
        return switch(base){
            case "int","integer","int32","smallint","tinyint","int16","int8" -> new Column(name,Type.INTEGER,false);
            case "bigint","int64" -> new Column(name,Type.BIGINT,false);
            case "char","varchar","string","text","fixedstring","date","datetime","timestamp","decimal","uint64","uint32" -> new Column(name,Type.TEXT,false);
            default -> null;
        };
    }
    @Override public final SourceAdapter attach(SourceAdapter snapshot,String url,String login,String password,
                                                 String cluster,int maxRows)throws Exception{
        try{
            if(!product.equals(snapshot.type()))throw new IllegalArgumentException("SOURCE_PRODUCT_MISMATCH");
            var a=address(url);
            var endpoint=new Endpoint(a.host(),a.port(),a.database(),login,password,null,a.transport(),"rivomesh-append");
            return new PublishedAppendSource(snapshot,cluster,maxRows,(sql,limit)->executeFeed(endpoint,sql,limit));
        }catch(Exception failure){
            try{snapshot.close();}catch(Exception close){failure.addSuppressed(close);}
            throw failure;
        }
    }
    protected abstract List<QueryTable> discover(Endpoint e,String table)throws Exception;
    /** Feed reads can require a different execution budget than interactive previews. */
    protected List<List<String>> executeFeed(Endpoint e,String sql,int limit)throws Exception{
        return execute(e,sql,limit);
    }
    protected abstract List<List<String>> execute(Endpoint e,String sql,int limit)throws Exception;
    protected String text(String name,int max){return "SUBSTR(CAST("+name+" AS STRING),1,"+max+")";}
    protected String stringLiteral(String hex){return "UNHEX('"+hex+"')";}
    private String literal(Column column,Object value)throws SQLException{
        if(value instanceof String s && column.type()==Type.TEXT)
            return stringLiteral(HexFormat.of().formatHex(s.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
        if((value instanceof Integer||value instanceof Long)&&column.type()!=Type.TEXT)return value.toString();
        throw new SQLException("INVALID_ANALYTICAL_PARAMETER");
    }
    @Override public final List<QueryTable> tables(Endpoint e,String schema,String table)throws SQLException{
        if(!e.database().equals(schema)||!identifier(schema)||SYSTEM.contains(schema)||table!=null&&!identifier(table))return List.of();
        try{
            return discover(e,table).stream().filter(t->schema.equals(t.schema())&&identifier(t.name())
                    &&(table==null||table.equals(t.name()))&&!t.columns().isEmpty()).limit(100).toList();
        }catch(Exception failure){throw new SQLException("ANALYTICAL_CATALOG_UNAVAILABLE",failure);}
    }
    @Override public final List<List<String>> read(Endpoint e,Select select,List<Object> parameters,int limit)throws SQLException{
        var tables=tables(e,select.schema(),select.table());
        if(tables.size()!=1||limit<1||limit>10001||parameters.size()!=select.predicates().size()
                ||Stream.concat(select.columns().stream(),select.predicates().stream())
                    .anyMatch(c->c.redacted()||!tables.getFirst().columns().contains(c)))
            throw new SQLException("ANALYTICAL_SCOPE_CHANGED");
        var fields=new StringJoiner(", ");
        int ordinal=0;
        for(var c:select.columns()){
            String name=quote(c.name());
            fields.add((c.type()==Type.TEXT?text(name,select.textCodePoints()+1):name)+" AS ws_c"+ordinal++);
        }
        var conditions=new ArrayList<String>();
        for(int i=0;i<parameters.size();i++){
            var c=select.predicates().get(i);
            conditions.add(quote(c.name())+" = "+literal(c,parameters.get(i)));
        }
        String sql="SELECT "+fields+" FROM "+quote(select.schema())+"."+quote(select.table())
                +(conditions.isEmpty()?"":" WHERE "+String.join(" AND ",conditions))+" LIMIT "+limit;
        try{return execute(e,sql,limit);}
        catch(Exception failure){throw new SQLException("ANALYTICAL_READ_FAILED",failure);}
    }

    protected static List<List<String>> rows(ResultSet r,int limit)throws SQLException{
        int width=r.getMetaData().getColumnCount();
        var result=new ArrayList<List<String>>();
        while(result.size()<limit&&r.next()){
            var row=new ArrayList<String>();
            for(int i=1;i<=width;i++)row.add(r.getString(i));
            result.add(row);
        }
        return result;
    }

    public abstract static class Jdbc extends AnalyticalReader {
        private final String driver;
        protected Jdbc(String product,String prefix,int port,String options,String driver){
            super(product,prefix,port,options,null);
            this.driver=driver;
        }
        @Override public boolean requireConnectedDatabaseScope(){return true;}
        protected Connection connect(Endpoint e)throws Exception{
            var properties=new Properties();
            properties.setProperty("user",e.login());
            properties.setProperty("password",e.credential());
            properties.setProperty("connectTimeout","3000");
            properties.setProperty("socketTimeout","5000");
            return Class.forName(driver).asSubclass(Driver.class).getDeclaredConstructor().newInstance().connect(url(e),properties);
        }
        @Override protected List<QueryTable> discover(Endpoint e,String table)throws Exception{
            String sql="""
                SELECT c.TABLE_NAME,c.COLUMN_NAME,c.DATA_TYPE FROM information_schema.COLUMNS c
                JOIN information_schema.TABLES t ON c.TABLE_SCHEMA=t.TABLE_SCHEMA AND c.TABLE_NAME=t.TABLE_NAME
                WHERE t.TABLE_TYPE='BASE TABLE' AND c.TABLE_SCHEMA=?
                """+(table==null?"":" AND c.TABLE_NAME=?")+" ORDER BY c.TABLE_NAME,c.ORDINAL_POSITION LIMIT 2048";
            var columns=new LinkedHashMap<String,List<Column>>();
            try(var db=connect(e);var st=db.prepareStatement(sql)){
                st.setQueryTimeout(4);
                st.setString(1,e.database());
                if(table!=null)st.setString(2,table);
                try(var r=st.executeQuery()){
                    while(r.next()){
                        var col=column(r.getString(2),r.getString(3));
                        if(col!=null)columns.computeIfAbsent(r.getString(1),k->new ArrayList<>()).add(col);
                    }
                }
            }
            return columns.entrySet().stream().map(x->new QueryTable(e.database(),x.getKey(),List.copyOf(x.getValue()))).toList();
        }
        @Override protected List<List<String>> execute(Endpoint e,String sql,int limit)throws Exception{
            try(var db=connect(e);var st=db.createStatement()){
                st.setQueryTimeout(4);
                try(var r=st.executeQuery(sql)){return rows(r,limit);}
            }
        }
    }
}
