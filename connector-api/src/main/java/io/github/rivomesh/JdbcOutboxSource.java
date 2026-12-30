package io.github.rivomesh;

import io.github.rivomesh.api.CaptureProvider;
import io.github.rivomesh.api.DatabaseSourceProvider;
import io.github.rivomesh.api.DatabaseSourceProvider.NativeSettings;
import java.util.function.BiFunction;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.*;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import java.util.function.UnaryOperator;

/** Application-maintained, ordered full row images. Never installs triggers or acknowledges source rows. */
public final class JdbcOutboxSource implements JournalBoundSource, io.github.rivomesh.api.ReplicationProfile.BoundCapture {
    private static final String ROUTE = "TRANSACTIONAL_OUTBOX";
    @Override public String captureRouteId() { return ROUTE; }

    /** Explicit selection uses the same validation and adapter as a legacy configured task. */
    public static <S> Map<String,CaptureProvider.Factory> factories(DatabaseSourceProvider.Configured<S> provider,
            BiFunction<NativeSettings,String,S> bind) {
        return Map.of(ROUTE, context -> openCatalog(provider, bind, context, true));
    }

    static <S> SourceAdapter openCatalog(DatabaseSourceProvider.Configured<S> provider,
            BiFunction<NativeSettings, String, S> bind, CaptureProvider.Context context, boolean outbox) throws Exception {
        var input = context.settings();
        var login = input.login();
        var source = new NativeSettings(input.clusterId(), login.endpoint(), login.username(), login.credential(),
                input.expectedVersion(), true, outbox, input.namespaces(), input.sourceTables());
        var settings = bind.apply(source, context.database());
        provider.validate(settings, context.maxRows());
        return provider.open(settings, new DatabaseSourceProvider.Context(context.journalNamespace(), null,
                context.maxRows(), input.namespaces(), input.sourceTables(), login.jdbc()));
    }
    @Override public void validateCheckpoint(SourcePosition position) {
        if (!position.getPayload().keySet().equals(java.util.Set.of("table","epoch","sequence")))
            throw new IllegalStateException("CAPTURE_ROUTE_CHANGED");
        seq(position);
    }

    private String generation;

    @Override public void bindGeneration(String value) {
        if (generation != null) throw new IllegalStateException("GENERATION_ALREADY_BOUND");
        if (value == null || value.isBlank()) throw new IllegalArgumentException("INVALID_GENERATION");
        generation = value;
    }

    @FunctionalInterface public interface Begin { Connection open() throws Exception; }
    @FunctionalInterface public interface Describe { TableSchema read(Connection db,TableSchema table) throws Exception; }
    private final Begin begin;
    private final Describe describe;
    private final SourceAdapter catalog;
    private final UnaryOperator<String> quote, controlColumn;
    private final JdbcSnapshotRows.RowDecoder decoder;
    private final String fields;
    private final boolean mysql;
    private final String name, cluster, scope;
    private final int maxRows;
    private final TableSchema table;
    private final String epoch;

    public static void validateCatalog(NativeSettings source, String database, String product, String prefix) {
        if (source.endpoint() == null || database == null || database.isBlank()
                || source.username() == null || source.username().isBlank()
                || source.clusterId() == null || !source.clusterId().matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
                || !source.singlePrimary())
            throw new IllegalArgumentException(product + "_SOURCE_CONFIGURATION_INVALID");
        if (!source.endpoint().startsWith(prefix)) throw new IllegalArgumentException("TARGET_URL_INVALID");
        validate(source);
    }

    public static void validate(NativeSettings source) {
        if (!source.streaming()) return;
        validateScope(source.databases(),source.tables());
    }

    public static void validateScope(List<String> databases, Map<String,List<String>> tables) {
        if (databases==null || tables==null || databases.size()!=1 || tables.size()!=1
                || tables.getOrDefault(databases.getFirst(),List.of()).size()!=1)
            throw new IllegalArgumentException("CATALOG_CHANGE_TABLE_REQUIRED");
        checkName(tables.get(databases.getFirst()).getFirst());
    }

    private static void checkName(String name) {
        if (!name.matches("[A-Za-z][A-Za-z0-9_]{0,56}") || name.regionMatches(true,0,"rm_cdc_",0,7))
            throw new IllegalArgumentException("CATALOG_CHANGE_TABLE_REQUIRED");
    }

    public static SourceAdapter bind(NativeSettings source, int maxRows, SourceAdapter catalog,
                                     Begin begin, JdbcSnapshotRows.RowDecoder decoder) throws Exception {
        return bind(source,maxRows,catalog,begin,decoder,true);
    }

    public static SourceAdapter bind(NativeSettings source, int maxRows, SourceAdapter catalog,
                                     Begin begin, JdbcSnapshotRows.RowDecoder decoder, boolean qualify) throws Exception {
        return bind(source,maxRows,catalog,begin,decoder,qualify,UnaryOperator.identity());
    }

    public static SourceAdapter bind(NativeSettings source, int maxRows, SourceAdapter catalog,
                                     Begin begin, JdbcSnapshotRows.RowDecoder decoder, boolean qualify,
                                     UnaryOperator<String> controlColumn) throws Exception {
        if (!source.streaming()) return catalog;
        validate(source);
        // Use the same transaction as the head when the catalog can read an existing session.
        Describe describe = catalog instanceof JdbcSnapshotSource snapshot
                ? snapshot::describe : (db, table) -> catalog.discover().getFirst();
        return new JdbcOutboxSource(catalog, source.clusterId(), maxRows, begin, describe,
                JdbcSnapshotRows::quote, null, decoder, qualify, controlColumn);
    }

    public JdbcOutboxSource(SourceAdapter catalog,String cluster,int maxRows,Begin begin,Describe describe,
                            UnaryOperator<String> quote,java.util.function.Function<TableSchema,String> projection,JdbcSnapshotRows.RowDecoder decoder,boolean qualify) throws Exception {
        this(catalog,cluster,maxRows,begin,describe,quote,projection,decoder,qualify,UnaryOperator.identity());
    }

    private JdbcOutboxSource(SourceAdapter catalog,String cluster,int maxRows,Begin begin,Describe describe,
                            UnaryOperator<String> quote,java.util.function.Function<TableSchema,String> projection,
                            JdbcSnapshotRows.RowDecoder decoder,boolean qualify,UnaryOperator<String> controlColumn) throws Exception {
        this.controlColumn=controlColumn;
        this.catalog=catalog;
        this.cluster=cluster;
        this.maxRows=maxRows;
        this.begin=begin;
        this.describe=describe;
        this.quote=quote;
        this.decoder=decoder;
        var selected=catalog.discover();
        if (selected.size()!=1) throw new IllegalArgumentException("CATALOG_CHANGE_TABLE_REQUIRED");
        table=selected.getFirst();
        name=table.name;
        checkName(name);
        scope=qualify ? quote.apply(table.database)+"." : "";
        mysql=projection!=null;
        fields=mysql?projection.apply(table):table.columns.stream().map(c->quote.apply(c.name))
                .collect(java.util.stream.Collectors.joining(","));
        if (table.primaryKey.isEmpty() || table.columns.stream().anyMatch(c->c.name.regionMatches(true,0,"_rm_",0,4)))
            throw new IllegalArgumentException("OUTBOX_SCHEMA_INVALID");
        try (var db=begin.open()) {
            epoch=head(db).epoch();
            try (var st=db.createStatement()) { st.executeQuery(projection()+" WHERE 1=0").close(); }
        }
    }

    private record Head(String epoch,long sequence) {}
    private Head head(Connection db) throws Exception {
        try (var query=db.prepareStatement("SELECT epoch,last_seq FROM "+scope+"rm_cdc_head WHERE table_name=?")) {
            query.setString(1,name);
            try (var rows=query.executeQuery()) {
                if (!rows.next()) throw gap();
                String id=rows.getString(1);
                long seq=rows.getLong(2);
                if (rows.wasNull() || seq<0 || id==null || !id.matches("[a-zA-Z0-9_-]{1,64}")
                        || epoch!=null && !epoch.equals(id) || rows.next()) throw gap();
                return new Head(id,seq);
            }
        }
    }

    private static IllegalStateException gap() { return new IllegalStateException("SOURCE_LOG_GAP"); }
    private SourcePosition at(long seq) {
        return new SourcePosition(1,type(),cluster,Map.of("epoch",epoch,"table",table.id,"sequence",Long.toString(seq)));
    }
    private long seq(SourcePosition pos) {
        long n=Long.parseLong(pos.getPayload().get("sequence"));
        if (n<0 || !at(n).equals(pos)) throw gap();
        return n;
    }
    private String prefix() { return "outbox/"+table.id+"/"+epoch+"/"; }
    @Override public boolean includes(SourcePosition position,String id) {
        if (!id.startsWith(prefix())) return false;
        long n=Long.parseLong(id.substring(prefix().length()));
        return n>0 && n<=seq(position);
    }
    @Override public String type() { return catalog.type(); }
    @Override public List<TableSchema> discover() { return List.of(table); }
    @Override public boolean covers(SourcePosition current,SourcePosition required) { return seq(current)>=seq(required); }
    @Override public SourcePosition position() throws Exception {
        try (var db=begin.open()) { return at(head(db).sequence()); }
    }
    @Override public void validateFailover(SourcePosition captured,List<SourcePosition> required) throws Exception {
        try (var db=begin.open()) {
            long last=head(db).sequence();
            validatePositions(last,captured,required);
            verify(db);
            // A current head can survive purging of the first transaction needed on resume.
            if (captured!=null && seq(captured)<last) readTransaction(db,seq(captured)+1);
        }
    }
    private void validatePositions(long last,SourcePosition captured,List<SourcePosition> required) {
        if (captured!=null && last<seq(captured) || required.stream().anyMatch(p->last<seq(p))) throw gap();
    }
    @Override public void checkTopology(SourcePosition captured,List<SourcePosition> required) throws Exception {
        validatePositions(seq(position()),captured,required);
    }
    @Override public void requireSeparateDatabase(String driver,String url,String username,String password) throws Exception {
        catalog.requireSeparateDatabase(driver,url,username,password);
    }
    @Override public boolean verifySeparateDestinationDatabase(Connection db,String driver,String url,
                                                               String username,String password) throws Exception {
        return catalog.verifySeparateDestinationDatabase(db,driver,url,username,password);
    }
    @Override public boolean verifySeparateJournalDatabase(Connection db,String driver,String url,
                                                           String username,String password) throws Exception {
        return catalog.verifySeparateJournalDatabase(db,driver,url,username,password);
    }
    @Override public void close() throws Exception { catalog.close(); }

    private void verify(Connection db) throws Exception {
        if (!Codec.encode(table).equals(Codec.encode(describe.read(db,table))))
            throw new IllegalStateException("SOURCE_SCHEMA_CHANGED_REQUIRES_PLAN");
    }
    @Override public Snapshot snapshot(TableSchema requested) throws Exception {
        if (!table.id.equals(requested.id)) throw gap();
        var db=begin.open();
        try {
            var baseline=at(head(db).sequence());
            verify(db);
            return mysql ? JdbcSnapshotRows.mysql(db,table,baseline,fields,decoder) : JdbcSnapshotRows.open(db,table,baseline,decoder);
        } catch(Exception error) {
            db.close();
            throw error;
        }
    }
    private String projection() {
        return "SELECT "+controlColumn.apply("_rm_ordinal")+","+controlColumn.apply("_rm_side")+","
                +controlColumn.apply("_rm_count")+","+fields
                +" FROM "+scope+quote.apply("rm_cdc_"+name);
    }

    private SourceTransaction next(long previous) throws Exception {
        try (var db=begin.open()) {
            long last=head(db).sequence();
            if (last<previous) throw gap();
            if (last==previous) return null;
            verify(db);
            return readTransaction(db,previous+1);
        }
    }
    private SourceTransaction readTransaction(Connection db,long number) throws Exception {
        var tx=new SourceTransaction();
        tx.id=prefix()+number;
        tx.streamGeneration = generation == null ? epoch : generation;
        tx.position=at(number);
        try (var query=db.prepareStatement(projection()+" WHERE "+controlColumn.apply("_rm_epoch")
                +"=? AND "+controlColumn.apply("_rm_seq")+"=? ORDER BY "+controlColumn.apply("_rm_ordinal")
                +","+controlColumn.apply("_rm_side"))) {
            query.setQueryTimeout(30);
            query.setString(1,epoch);
            query.setLong(2,number);
            try (var rows=query.executeQuery()) {
                int count=0;
                Change pending=null;
                while(rows.next()) {
                    int ordinal=rows.getInt(1);
                    String side=rows.getString(2);
                    int total=rows.getInt(3);
                    if (side==null || total<1 || total>maxRows || count!=0 && count!=total
                            || ordinal!=tx.changes.size()+1 || ordinal>total) throw gap();
                    count=total;
                    var image=new ArrayList<Cell>();
                    for(int i=0;i<table.columns.size();i++) image.add(decoder==null ? JdbcSnapshotRows.cell(rows,i+4,table.columns.get(i),table.sourceEngine) : decoder.read(table,i,rows,i+4));
                    var change=pending==null?new Change():pending;
                    if (pending!=null && !"U1".equals(side)) throw gap();
                    switch (side) {
                        case "I" -> { change.operation=Change.Operation.INSERT; change.after=image; }
                        case "D" -> { change.operation=Change.Operation.DELETE; change.before=image; }
                        case "U0" -> { change.before=image; pending=change; continue; }
                        case "U1" -> {
                            if (pending==null) throw gap();
                            change.operation=Change.Operation.UPDATE;
                            change.after=image;
                            pending=null;
                        }
                        default -> throw gap();
                    }
                    change.eventId=tx.id+"/"+ordinal;
                    change.tableId=table.id;
                    change.schemaVersion=table.version;
                    tx.changes.add(change);
                }
                if (count==0 || pending!=null || tx.changes.size()!=count) throw gap();
            }
        }
        tx.validate();
        return tx;
    }

    @Override public Stream stream(SourcePosition captured,Receiver receiver) {
        return new OrderedChangeReader(seq(captured),receiver,this::next);
    }
}
