package io.github.rivomesh;

import com.github.shyiko.mysql.binlog.BinaryLogClient;
import com.github.shyiko.mysql.binlog.event.*;
import com.github.shyiko.mysql.binlog.network.SSLMode;
import io.github.rivomesh.api.NativeSnapshotProvider.SourceSettings;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.*;
import java.net.URI;
import java.sql.*;
import java.util.*;
import static io.github.rivomesh.MysqlTableRows.quote;

/** Single InnoDB table, file/offset checkpoints. The operator rotates the epoch on RESET MASTER or promotion. */
final class MariaRowLog implements JournalBoundSource, io.github.rivomesh.api.ReplicationProfile.BoundCapture {
    @Override public String captureRouteId() { return "TRANSACTION_LOG"; }
    @Override public void validateCheckpoint(SourcePosition position) {
        if (!"MARIADB_ROW_V1".equals(position.getPayload().get("protocol")))
            throw new IllegalStateException("CAPTURE_ROUTE_CHANGED");
        number(position);
    }

    private final MysqlCatalogSnapshot base;
    private final SourceSettings settings;
    private final TableSchema table;
    private final String qualified, epoch, schema, origin;
    private final long replica;
    private final int limit;
    private String generation;
    static MariaRowLog openConfigured(MysqlCatalogSnapshot base,SourceSettings settings,int limit)throws Exception{
        var tables=base.discover();
        if(tables.size()!=1)return null;
        var t=tables.getFirst();
        try(var db=MysqlCatalogSnapshot.open(settings.login());
            var lookup=db.prepareStatement("SELECT 1 FROM information_schema.tables WHERE table_schema=? AND table_name='rm_binlog_config' AND table_type='BASE TABLE'")){
            lookup.setString(1,t.database);
            try(var found=lookup.executeQuery()){if(!found.next())return null;}
            try(var q=db.prepareStatement("SELECT replica_id,source_epoch FROM "+quote(t.database)+".rm_binlog_config WHERE table_name=?")){
            q.setString(1,t.name);
            try(var r=q.executeQuery()){
                if(!r.next())return null;
                long id=r.getLong(1);
                String epoch=r.getString(2);
                if(id<1||id>4294967295L||epoch==null||!epoch.matches("[A-Za-z0-9_-]{1,64}")||r.next())throw gap();
                return new MariaRowLog(base,settings,t,id,epoch,limit);
            }
            }
        }
    }
    private MariaRowLog(MysqlCatalogSnapshot b,SourceSettings s,TableSchema t,long id,String e,int n)throws Exception{
        origin=b.position().getPayload().get("identity");
        base=b;settings=s;table=t;replica=id;epoch=e;limit=n;
        qualified=quote(t.database)+"."+quote(t.name);
        schema=Codec.sha256(Codec.encode(t));
        if(t.primaryKey.isEmpty())throw gap();
        for(var c:t.columns){
            String kind=t.properties.get("mysql.type."+c.name);
            if(kind==null||!(Set.of("tinyint","smallint","mediumint","int","bigint").contains(kind)&&!c.sourceType.toLowerCase(Locale.ROOT).contains("unsigned")
                    ||kind.equals("decimal") && c.type==TableSchema.Type.DECIMAL
                    ||kind.equals("varchar")&&"utf8mb4".equals(c.charset))||c.generationExpression!=null&&!c.generationExpression.isBlank())
                throw new IllegalArgumentException("MARIADB_BINLOG_COLUMN_UNSUPPORTED");
        }
    }
    private static IllegalStateException gap(){return new IllegalStateException("MARIADB_BINLOG_BOUNDARY");}
    public void bindGeneration(String g){generation=Objects.requireNonNull(g);}
    public String type(){return base.type();}
    public List<TableSchema> discover(){return List.of(table);}
    public SnapshotStructure projectedSnapshotStructure(){return base.projectedSnapshotStructure();}
    public void requireSeparateDatabase(String d,String url,String u,String p){base.requireSeparateDatabase(d,url,u,p);}
    private SourcePosition at(String file,long pos){
        if(!file.matches("[a-zA-Z0-9_.-]+[.][0-9]{6,}")||pos<4)throw gap();
        return new SourcePosition(1,type(),settings.clusterId(),Map.of("origin",origin,"epoch",epoch,"file",file,"offset",""+pos,"table",table.id,"schema",schema,"protocol","MARIADB_ROW_V1"));
    }
    private String file(SourcePosition p){return p.getPayload().get("file");}
    private long offset(SourcePosition p){return Long.parseLong(p.getPayload().get("offset"));}
    private long number(SourcePosition p){
        if(!at(file(p),offset(p)).equals(p))throw gap();
        return Long.parseLong(file(p).substring(file(p).lastIndexOf('.')+1));
    }
    public boolean covers(SourcePosition p,SourcePosition q){
        if(!file(p).substring(0,file(p).lastIndexOf('.')).equals(file(q).substring(0,file(q).lastIndexOf('.'))))throw gap();
        int cmp=Long.compare(number(p),number(q));
        return cmp>0||cmp==0&&offset(p)>=offset(q);
    }
    private String prefix(){return "maria/"+table.id+"/"+epoch+"/";}
    public boolean includes(SourcePosition p,String id){
        if(!id.startsWith(prefix()))return false;
        String[] parts=id.substring(prefix().length()).split("/");
        return covers(p,at(parts[0],Long.parseLong(parts[1])));
    }
    private SourcePosition head(Statement q)throws Exception{
        try(var r=q.executeQuery("SELECT @@log_bin,@@global.binlog_format,@@global.binlog_row_image,@@server_id,@@log_bin_compress")){
            if(!r.next()||!r.getBoolean(1)||!"ROW".equals(r.getString(2))||!"FULL".equals(r.getString(3))||replica==r.getLong(4)||r.getBoolean(5))throw gap();
        }
        try(var r=q.executeQuery("SHOW MASTER STATUS")){
            if(!r.next()||!r.getString(3).isEmpty()||!r.getString(4).isEmpty())throw gap();
            return at(r.getString(1),r.getLong(2));
        }
    }
    public SourcePosition position()throws Exception{
        try(var db=MysqlCatalogSnapshot.open(settings.login());var q=db.createStatement()){return head(q);}
    }
    public void validateFailover(SourcePosition p,List<SourcePosition> deps)throws Exception{checkTopology(p,deps);}
    public void checkTopology(SourcePosition p,List<SourcePosition> deps)throws Exception{
        try(var db=MysqlCatalogSnapshot.open(settings.login());var q=db.createStatement()){
            if(!origin.equals(base.position().getPayload().get("identity"))||!schema.equals(Codec.sha256(Codec.encode(base.describe(db,table.database,table.name)))))throw gap();
            var h=head(q);
            var files=new HashMap<String,Long>();
            try(var r=q.executeQuery("SHOW BINARY LOGS")){while(r.next())files.put(r.getString(1),r.getLong(2));}
            var all=new ArrayList<>(deps);if(p!=null)all.add(p);
            for(var a:all)if(!covers(h,a)||files.getOrDefault(file(a),0L)<offset(a))throw gap();
        }
    }
    public Snapshot snapshot(TableSchema t)throws Exception{
        if(!schema.equals(Codec.sha256(Codec.encode(t))))throw gap();
        var rows=new ArrayList<List<Cell>>();
        SourcePosition start;
        try(var db=MysqlCatalogSnapshot.open(settings.login());var q=db.createStatement()){
            q.setQueryTimeout(10);
            q.execute("SET SESSION lock_wait_timeout=10");
            q.execute("LOCK TABLES "+qualified+" READ");
            start=head(q);
            if(!schema.equals(Codec.sha256(Codec.encode(base.describe(db,t.database,t.name)))))throw gap();
            try(var r=q.executeQuery("SELECT "+MysqlTableRows.readColumns(t)+" FROM "+qualified+" ORDER BY "+String.join(",",t.primaryKey.stream().map(MysqlTableRows::quote).toList())+" LIMIT 10001")){
                while(r.next()){
                    if(rows.size()==10000)throw new IllegalStateException("MARIADB_SNAPSHOT_LIMIT");
                    var row=new ArrayList<Cell>();
                    for(int i=0;i<t.columns.size();i++)row.add(MysqlTableRows.jdbc(t,i,r,i+1));
                    rows.add(row);
                }
            }
        }
        return new Snapshot(){
            int index;
            public SourcePosition baseline(){return start;}
            public List<List<Cell>> next(int count){int i=index;index=Math.min(rows.size(),i+count);return rows.subList(i,index);}
            public void close(){}
        };
    }
    public void close(){base.close();}
    public Stream stream(SourcePosition p,Receiver receiver)throws Exception{
        checkTopology(p,List.of());
        var login=settings.login();
        var uri=URI.create(login.endpoint().substring(5));
        if(uri.getHost()==null||uri.getUserInfo()!=null)throw gap();
        var c=new BinaryLogClient(uri.getHost(),uri.getPort()<0?3306:uri.getPort(),login.username(),login.credential());
        c.setSSLMode("127.0.0.1".equals(uri.getHost())&&"useSSL=false".equals(uri.getQuery())?SSLMode.DISABLED:SSLMode.VERIFY_IDENTITY);
        c.setServerId(replica);c.setKeepAlive(false);c.setBinlogFilename(file(p));c.setBinlogPosition(offset(p));
        var reader=new Reader(c,receiver,file(p));
        c.registerLifecycleListener(reader);
        c.registerEventListener(reader::accept);
        try{c.connect(10000);return reader;}catch(Exception e){c.disconnect();throw e;}
    }
    private final class Reader extends BinaryLogClient.AbstractLifecycleListener implements Stream {
        final BinaryLogClient client;
        final Receiver receiver;
        final Map<Long,Boolean> maps=new HashMap<>();
        volatile Exception failure;
        String file;
        SourceTransaction tx=new SourceTransaction();
        Reader(BinaryLogClient c,Receiver r,String f){client=c;receiver=r;file=f;}
        public void onCommunicationFailure(BinaryLogClient c,Exception e){failure=e;}
        public void onEventDeserializationFailure(BinaryLogClient c,Exception e){failure=e;}
        public void check()throws Exception{if(failure!=null)throw failure;if(!client.isConnected())throw gap();}
        public void close()throws Exception{receiver.cancelled();client.disconnect();}
        List<Cell> image(Object[] row){
            if(row==null)return null;
            if(row.length!=table.columns.size())throw gap();
            var values=new ArrayList<Cell>();
            for(Object v:row){
                if(v!=null&&!(v instanceof String||v instanceof Number))throw gap();
                if(table.columns.get(values.size()).type==TableSchema.Type.DECIMAL
                        && v!=null && !(v instanceof java.math.BigDecimal))throw gap();
                values.add(MysqlTableRows.binlog(table,values.size(),v));
            }
            return values;
        }
        void add(long id,Object[] before,Object[] after){
            if(!maps.containsKey(id))throw gap();
            if(!maps.get(id))return;
            if(tx.changes.size()>=limit)throw gap();
            var change=new Change();
            change.tableId=table.id;change.schemaVersion=table.version;
            change.operation=before==null?Change.Operation.INSERT:after==null?Change.Operation.DELETE:Change.Operation.UPDATE;
            change.before=image(before);change.after=image(after);tx.changes.add(change);
        }
        void accept(Event e){
            if(failure!=null)return;
            try{
                EventData data=e.getData();
                if(data instanceof RotateEventData d){
                    if(!tx.changes.isEmpty())throw gap();
                    file=d.getBinlogFilename();maps.clear();
                }else if(data instanceof TableMapEventData d){
                    maps.put(d.getTableId(),table.database.equals(d.getDatabase())&&table.name.equals(d.getTable()));
                }else if(data instanceof WriteRowsEventData d){
                    for(var row:d.getRows())add(d.getTableId(),null,row);
                }else if(data instanceof DeleteRowsEventData d){
                    for(var row:d.getRows())add(d.getTableId(),row,null);
                }else if(data instanceof UpdateRowsEventData d){
                    for(var row:d.getRows())add(d.getTableId(),row.getKey(),row.getValue());
                }else if(data instanceof QueryEventData d){
                    if(!"BEGIN".equalsIgnoreCase(d.getSql()))throw gap();
                }else if(data instanceof XidEventData){
                    maps.clear();
                    if(tx.changes.isEmpty())return;
                    long end=((EventHeaderV4)e.getHeader()).getNextPosition();
                    tx.position=at(file,end);tx.id=prefix()+file+"/"+end;
                    tx.streamGeneration=Objects.requireNonNullElse(generation,epoch);
                    for(int i=0;i<tx.changes.size();i++)tx.changes.get(i).eventId=tx.id+"/"+i;
                    tx.validate();receiver.committed(tx);tx=new SourceTransaction();
                }else {
                    var kind=e.getHeader().getEventType();
                    switch(kind){
                        // The connector reports these metadata events without a MARIADB_ prefix.
                        // Only XID above can commit rows or advance the durable offset.
                        case FORMAT_DESCRIPTION, HEARTBEAT, MARIADB_GTID, MARIADB_GTID_LIST,
                             BINLOG_CHECKPOINT, ANNOTATE_ROWS, STOP -> {}
                        default -> throw new IllegalStateException("MARIADB_UNSUPPORTED_"+kind);
                    }
                }
            }catch(Exception ex){failure=ex;}
        }
    }
}
