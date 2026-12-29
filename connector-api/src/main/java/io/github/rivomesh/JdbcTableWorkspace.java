package io.github.rivomesh;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.JdbcWorkspaceWriteProvider.Identity;
import io.github.rivomesh.api.RestrictedJdbcQueryProvider;
import io.github.rivomesh.api.RestrictedJdbcQueryProvider.*;
import io.github.rivomesh.api.WorkspaceExtension;
import io.github.rivomesh.cdc.Codec;
import java.sql.*;
import java.util.*;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/** Shared implementation for ordinary, explicitly qualified JDBC base tables.
 * Catalog SQL, connection parameters and identifier folding belong to each adapter. */
public final class JdbcTableWorkspace {
    private JdbcTableWorkspace() {}
    public enum Page { FIRST, LIMIT, FETCH, ROWNUM }
    @FunctionalInterface
    public interface OwnerKeys {
        List<String> primaryColumns(Connection db,String owner,String table)throws SQLException;
    }
    public record Profile(String product,String driver,String prefix,int port,String fallbackDatabase,
                          String options,boolean upper,Page page,String current,String tables,OwnerKeys ownerKeys) {
        public Profile(String product,String driver,String prefix,int port,String fallbackDatabase,
                       String options,boolean upper,Page page,String current,String tables){
            this(product,driver,prefix,port,fallbackDatabase,options,upper,page,current,tables,null);
        }
        public String physical(String name) {
            if (!name.matches("[a-zA-Z_][a-zA-Z_0-9]{0,62}")) throw new IllegalArgumentException("INVALID_IDENTIFIER");
            return upper ? name.toUpperCase(Locale.ROOT) : lower(name);
        }
        String quote(String name) { return "\""+physical(name)+"\""; }
        String qualified(String schema,String table) { return ownerKeys==null?quote(schema)+"."+quote(table):quote(table); }
        String database(Connection db)throws SQLException {
            try (var s=db.createStatement()) {
                s.setQueryTimeout(4);
                try(var r=s.executeQuery(current)){
                    if(!r.next())throw new SQLException("CATALOG_MISSING");
                    String name=r.getString(1);
                    if(name==null||name.isBlank()||r.next())throw new SQLException("CATALOG_AMBIGUOUS");
                    return name.strip();
                }
            }
        }
        Address address(String url){
            if(url!=null&&options.startsWith("?")&&!url.contains("?"))url+=options;
            if(url==null||!url.startsWith(prefix)||!url.endsWith(options))throw invalid();
            String suffix=url.substring(prefix.length(),url.length()-options.length());
            var match=Pattern.compile("([A-Za-z0-9][A-Za-z0-9.-]{0,252})(?::([0-9]{1,5}))?(?:/([A-Za-z0-9_][A-Za-z0-9_.-]{0,62}))?").matcher(suffix);
            if(!match.matches() || (fallbackDatabase==null)==(match.group(3)==null))throw invalid();
            int selected=match.group(2)==null?port:Integer.parseInt(match.group(2));
            if(selected<1||selected>65535)throw invalid();
            return new Address(match.group(1),selected,fallbackDatabase==null?match.group(3):fallbackDatabase,"disable");
        }
        private IllegalArgumentException invalid(){return new IllegalArgumentException("CONNECTION_QUERY_PROFILE_ENDPOINT_UNSUPPORTED");}
        Connection connect(Endpoint e,Transport transport)throws SQLException{
            if(!"disable".equals(e.sslMode())||e.rootCertificatePath()!=null
                    ||transport!=null && (transport.trustStorePath()!=null||transport.trustServerCertificate()))
                throw new SQLException("UNSUPPORTED_TRANSPORT");
            String url=prefix+e.host()+":"+e.port()+(fallbackDatabase==null?"/"+e.database():"")+options;
            var address=address(url);
            if(!address.database().equalsIgnoreCase(e.database()))throw new SQLException("DATABASE_MISMATCH");
            Connection db;
            if(transport!=null && transport.jdbc()!=null) db=transport.jdbc().open(driver,url,e.login(),e.credential(),Map.of());
            else {
                try {Class.forName(driver);}catch(ClassNotFoundException missing){throw new SQLException("DRIVER_UNAVAILABLE",missing);}
                db=DriverManager.getConnection(url,e.login(),e.credential());
            }
            try {
                if(!database(db).equalsIgnoreCase(e.database()))throw new SQLException("DATABASE_MISMATCH");
                return db;
            }catch(SQLException|RuntimeException error){db.close();throw error;}
        }
        boolean allowed(String schema){
            return RestrictedJdbcQueryProvider.catalogIdentifier(schema)&&!schema.startsWith("sys_")
                    &&!Set.of("sys","system","information_schema","pg_catalog","syscat","sysibm","sysstat","sysfun","sysproc","sysadmin","syspublic","ctxsys","xdb","mdsys","dbsnmp","outln").contains(schema);
        }
        // The connector returns only ordinary tables. No identifiers supplied by clients enter this SQL.
        List<Ref> lookup(Connection db,String schema,String table)throws SQLException{
            if(schema!=null&&!allowed(schema) || table!=null&&!RestrictedJdbcQueryProvider.catalogIdentifier(table))return List.of();
            if(schema==null&&table!=null)return List.of();
            String sql="SELECT ws_owner,ws_name,ws_id FROM ("+tables+") w WHERE 1=1"
                    +(schema==null?"":" AND ws_owner=?")+(table==null?"":" AND ws_name=?");
            List<Ref> refs=new ArrayList<>();
            try(var s=db.prepareStatement(sql)){
                s.setQueryTimeout(4);
                s.setMaxRows(table==null?2048:2);
                if(schema!=null)s.setString(1,physical(schema));
                if(table!=null)s.setString(2,physical(table));
                try(var r=s.executeQuery()){
                    while(r.next()){
                        String owner=r.getString(1).strip(),name=r.getString(2).strip(),id=r.getString(3);
                        if(allowed(lower(owner)) && RestrictedJdbcQueryProvider.catalogIdentifier(lower(name))
                                && owner.equals(physical(owner)) && name.equals(physical(name)) && id!=null
                                && (schema==null||schema.equals(lower(owner))) && (table==null||table.equals(lower(name))))
                            refs.add(new Ref(lower(owner),lower(name),id));
                    }
                }
            }
            return refs;
        }
        Shape describe(Connection db,Ref ref)throws SQLException{
            var fields=new LinkedHashMap<String,Integer>();
            var definition=new StringBuilder();
            boolean editable=true;
            try(var s=db.createStatement()){
                s.setQueryTimeout(4);
                try(var r=s.executeQuery("SELECT * FROM "+qualified(ref.schema,ref.name)+" WHERE 1=0")){
                    var meta=r.getMetaData();
                    for(int i=1;i<=meta.getColumnCount();i++){
                        String name=meta.getColumnName(i);
                        if(!RestrictedJdbcQueryProvider.catalogIdentifier(lower(name))||!physical(name).equals(name)) {
                            editable=false;continue;
                        }
                        int type=meta.getColumnType(i);
                        definition.append(name).append('/').append(type).append('/').append(meta.getPrecision(i))
                                .append('/').append(meta.getScale(i)).append('/').append(meta.isNullable(i)).append('|');
                        if((type==Types.DECIMAL||type==Types.NUMERIC)&&meta.getScale(i)==0
                                &&meta.getPrecision(i)>0&&meta.getPrecision(i)<=18)type=Types.BIGINT;
                        if(type!=Types.BIGINT && type!=Types.INTEGER || meta.isAutoIncrement(i))editable=false;
                        if(type==Types.BIGINT||type==Types.INTEGER||type==Types.VARCHAR||type==Types.NVARCHAR){
                            if(fields.put(name,type)!=null)throw new SQLException("DUPLICATE_COLUMN");
                        }
                    }
                }
            }
            return new Shape(ref,fields,editable,definition.toString());
        }
        Keyed keyed(Connection db,String schema,String table)throws SQLException{
            var refs=lookup(db,schema,table);
            if(refs.size()!=1)return null;
            var shape=describe(db,refs.getFirst());
            if(!shape.editable||shape.fields.size()<2||shape.fields.size()>64)return null;
            String key;
            if(ownerKeys!=null){
                var keys=ownerKeys.primaryColumns(db,schema,table);
                if(keys.size()!=1||!shape.fields.containsKey(keys.getFirst()))return null;
                key=keys.getFirst();
            }else try(var r=db.getMetaData().getPrimaryKeys(null,physical(schema),physical(table))){
                if(!r.next()||!physical(table).equals(r.getString("TABLE_NAME"))||
                        !physical(schema).equals(r.getString("TABLE_SCHEM")))return null;
                key=r.getString("COLUMN_NAME");
                if(!shape.fields.containsKey(key)||r.next())return null;
            }
            String database=database(db);
            var signature=Codec.sha256(product+"|"+database+"|"+shape.ref+"|"+key+"|"+shape.definition);
            return new Keyed(shape,key,new Identity(database,shape.ref.id,key,signature));
        }
    }
    private static String lower(String name){return name.toLowerCase(Locale.ROOT);}
    record Ref(String schema,String name,String id){}
    record Shape(Ref ref,Map<String,Integer> fields,boolean editable,String definition){}
    record Keyed(Shape shape,String key,Identity identity){}

    public static class Reader implements RestrictedJdbcQueryProvider,RestrictedJdbcQueryProvider.Dialect {
        private final Profile profile;
        protected Reader(Profile profile){this.profile=profile;}
        public String product(){return profile.product;}
        public boolean connectionRolesOnly(){return true;}
        public boolean supportsIndependentProfile(){return false;}
        public boolean supportsSavedQueries(){return true;}
        public TrustFormat trustFormat(){return TrustFormat.KEYSTORE;}
        public Address address(String url){return profile.address(url);}
        public Dialect dialect(){return this;}
        public Connection open(Endpoint e)throws SQLException{return profile.connect(e,null);}
        public Connection open(Endpoint e,Transport transport)throws SQLException{return profile.connect(e,transport);}
        public boolean allowedSchema(String schema){return profile.allowed(schema);}
        public List<String> querySchemas(Connection db)throws SQLException{
            return profile.lookup(db,null,null).stream().map(Ref::schema).distinct().sorted().toList();
        }
        public List<QueryTable> queryTables(Connection db,String schema)throws SQLException{return queryTables(db,schema,null);}
        public List<QueryTable> queryTables(Connection db,String schema,String table)throws SQLException{
            var result=new ArrayList<QueryTable>();
            long start=System.nanoTime();
            for(var ref:profile.lookup(db,schema,table)){
                if(result.size()>=100||System.nanoTime()-start>3_000_000_000L)break;
                Shape shape;
                try {shape=profile.describe(db,ref);}catch(SQLException denied){if(table!=null)throw denied;continue;}
                var columns=new ArrayList<Column>();
                shape.fields.forEach((name,type)->columns.add(new Column(lower(name),switch(type){
                    case Types.INTEGER -> Type.INTEGER;
                    case Types.BIGINT -> Type.BIGINT;
                    default -> Type.TEXT;
                },false)));
                if(!columns.isEmpty())result.add(new QueryTable(schema,ref.name,List.copyOf(columns)));
            }
            return List.copyOf(result);
        }
        public boolean rowLimitFirst(){return profile.page==Page.FIRST;}
        public String compile(Select select){
            String projection=String.join(",",select.columns().stream().map(c->{
                String column=profile.quote(c.name());
                if(c.redacted())return "NULL";
                return c.type()==Type.TEXT?"SUBSTR("+column+",1,"+(select.textCodePoints()+1)+")":column;
            }).toList());
            String where=String.join(" AND ",select.predicates().stream().map(c->profile.quote(c.name())+"=?").toList());
            String sql="SELECT "+(rowLimitFirst()?"FIRST ? ":"")+projection+" FROM "+profile.qualified(select.schema(),select.table())
                    +(where.isEmpty()?"":" WHERE "+where);
            return switch(profile.page){
                case FIRST -> sql;
                case FETCH -> sql+" FETCH FIRST ? ROWS ONLY";
                case LIMIT -> sql+" LIMIT ?";
                case ROWNUM -> "SELECT * FROM ("+sql+") WHERE ROWNUM <= ?";
            };
        }
        public boolean secure(Connection db,StatementUse use,String database,String login,Select select)throws SQLException{
            if(!database.equalsIgnoreCase(profile.database(db))||!login.equalsIgnoreCase(db.getMetaData().getUserName()))return false;
            // ConnectionQuery rolls back after streaming the bounded result.
            if(db.getAutoCommit())db.setAutoCommit(false);
            var found=queryTables(db,select.schema(),select.table());
            return found.size()==1 && Stream.concat(select.columns().stream(),select.predicates().stream())
                    .allMatch(found.getFirst().columns()::contains);
        }
    }

    public static class Lineage implements WorkspaceExtension.Lineage {
        private final Profile profile;
        protected Lineage(Profile profile){this.profile=profile;}
        private static final String ID="(?:[A-Za-z_][A-Za-z_0-9]{0,62}|\"[A-Za-z_][A-Za-z_0-9]{0,62}\")";
        private static final Pattern QUERY=Pattern.compile("\\s*(?i:select)\\s+(?:(?i:first)\\s+[0-9]{1,9}\\s+)?(\\*|"+ID+"(?:\\s*,\\s*"+ID+
                "){0,63})\\s+(?i:from)\\s+(?:("+ID+")\\.)?("+ID+")(?:\\s+(?i:limit\\s+[0-9]{1,9}|fetch\\s+first\\s+[0-9]{1,9}\\s+rows\\s+only))?\\s*;?\\s*");
        public Descriptor descriptor(){
            return new Descriptor(profile.product,"result.origin",1,View.TABLE,Set.of(Action.QUERY),500);
        }
        private static Origin denied(){return new Origin(null,null,null,List.of(),"UNVERIFIED_RESULT");}
        private String name(String id){
            return id.startsWith("\"")?id.substring(1,id.length()-1):profile.physical(id);
        }
        public Origin inspectRestricted(Connection db,Select select,String sql)throws SQLException{
            if(select.columns().stream().anyMatch(c->c.redacted())||!select.predicates().isEmpty())return denied();
            var names=select.columns().stream().map(c->profile.physical(c.name())).toList();
            return origin(profile.keyed(db,select.schema(),select.table()),names,true);
        }
        public Origin inspect(Connection db,ResultSetMetaData meta,String sql)throws SQLException{
            if(sql==null||sql.length()>8192||meta==null)return denied();
            var match=QUERY.matcher(sql);
            if(!match.matches())return denied();
            if((match.group(2)==null)!=(profile.ownerKeys!=null))return denied();
            String schema=match.group(2)==null?db.getMetaData().getUserName():name(match.group(2)),table=name(match.group(3));
            if(!schema.equals(profile.physical(schema))||!table.equals(profile.physical(table)))return denied();
            var source=profile.keyed(db,lower(schema),lower(table));
            if(source==null)return denied();
            var names=match.group(1).equals("*")?List.copyOf(source.shape.fields.keySet()):
                    Arrays.stream(match.group(1).split("\\s*,\\s*")).map(this::name).toList();
            if(names.size()!=meta.getColumnCount())return denied();
            for(int i=1;i<=names.size();i++){
                String column=names.get(i-1);
                String owner=meta.getSchemaName(i),relation=meta.getTableName(i);
                if(owner!=null&&!owner.isBlank()&&!schema.equals(owner)
                        ||relation!=null&&!relation.isBlank()&&!table.equals(relation)
                        ||!column.equals(meta.getColumnLabel(i))||!column.equals(meta.getColumnName(i)))return denied();
            }
            return origin(source,names,false);
        }
        private Origin origin(Keyed source,List<String> names,boolean normalized){
            if(source==null||names.size()!=source.shape.fields.size()
                    ||!new HashSet<>(names).equals(source.shape.fields.keySet()))return denied();
            var columns=new ArrayList<Column>();
            for(String name:names){
                boolean key=name.equals(source.key);
                columns.add(new Column(columns.size(),normalized?lower(name):name,source.shape.fields.get(name),key,!key));
            }
            return new Origin(source.identity.database(),source.shape.ref.schema,source.shape.ref.name,columns,null,source.identity);
        }
    }

    public static class Plan extends JdbcGridPlan {
        private final Profile profile;
        protected Plan(Profile profile){this.profile=profile;}
        public Descriptor descriptor(){
            return new Descriptor(profile.product,"change.plan",1,View.TABLE,Set.of(Action.INSERT,Action.UPDATE,Action.DELETE),16);
        }
        protected String quote(String name){return profile.quote(name);}
        protected String target(String schema,String table){return profile.qualified(schema,table);}
        protected String predicate(String name,boolean key){return quote(name)+" = ?";}
    }

    public static class Writer extends JdbcGridWriter<Keyed> {
        private final Profile profile;
        protected Writer(Profile profile){this.profile=profile;}
        public String product(){return profile.product;}
        protected JdbcGridPlan planner(){return new Plan(profile);}
        protected Connection open(Endpoint endpoint,Transport transport)throws SQLException{return profile.connect(endpoint,transport);}
        protected void begin(Connection db,Endpoint endpoint,Table table,Identity identity)throws SQLException{
            db.setTransactionIsolation(Connection.TRANSACTION_SERIALIZABLE);
            db.setAutoCommit(false);
        }
        protected Keyed verify(Connection db,Table table,Identity identity)throws SQLException{
            var source=profile.keyed(db,lower(table.schema()),lower(table.name()));
            var names=new HashSet<String>();
            table.fields().keySet().forEach(n->names.add(profile.physical(n)));
            names.add(profile.physical(table.key()));
            if(source==null||!source.identity.equals(identity)||!profile.physical(table.key()).equals(source.key)
                    ||names.size()!=table.fields().size()+1||!names.equals(source.shape.fields.keySet()))
                throw new Rejection("WORKSPACE_WRITE_DESTINATION_CHANGED");
            return source;
        }
        protected void bind(PreparedStatement st,Keyed source,JdbcGridPlan.Parameter p,JsonNode value,
                            List<Parameter> params)throws SQLException{
            int type=source.shape.fields.get(profile.physical(p.name()));
            params.add(new Parameter(type==Types.BIGINT?Type.BIGINT:Type.INTEGER,value.isNull()?null:value.asText()));
            int i=params.size();
            if(value.isNull())st.setNull(i,type);
            else if(type==Types.BIGINT&&value.isIntegralNumber()&&value.canConvertToLong())st.setLong(i,value.longValue());
            else if(type==Types.INTEGER&&value.isIntegralNumber()&&value.canConvertToInt())st.setInt(i,value.intValue());
            else throw new IllegalArgumentException("INVALID_GRID_NUMBER");
        }
    }
}
