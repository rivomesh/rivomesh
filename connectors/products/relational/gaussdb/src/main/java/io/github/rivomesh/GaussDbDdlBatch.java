package io.github.rivomesh;

import io.github.rivomesh.api.JdbcTargetSchemaChanges;
import io.github.rivomesh.api.JdbcTargetSchemaChanges.ZeroFilteredIndex;
import io.github.rivomesh.api.JdbcTargetSchemaChanges.Alteration;
import io.github.rivomesh.api.JdbcTargetSchemaChanges.LifecycleChange;
import com.fasterxml.jackson.annotation.JsonInclude;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.TableSchema;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Pattern;

/** Proves portable schema changes against the retained commit and the current table catalog. */
public final class GaussDbDdlBatch {
    public static final String REQUIRES_PLAN = "GAUSSDB_DDL_REQUIRES_PLAN";
    static final String ORIGINAL_TABLE = "gaussdb.ddl.originalTable";
    static final String PREVIOUS_TABLE = "gaussdb.ddl.previousTable";
    private static final String DROPPED_TABLE = "gaussdb.ddl.droppedTable";
    private static final String ID = "([a-z_][a-z0-9_]{0,62})";
    private static final String TABLE = ID + "\\s*\\.\\s*" + ID;
    private static final String ALTER = "ALTER\\s+TABLE\\s+" + TABLE;
    private static final Pattern ADD = sql(ALTER + "\\s+ADD\\s+COLUMN\\s+" + ID
            + "\\s+(?:pg_catalog\\s*\\.\\s*)?(?:\"varchar\"|varchar|character\\s+varying)\\s*\\(\\s*([1-9][0-9]{0,3})\\s*\\)");
    private static final Pattern ADD_SCALAR = sql(ALTER + "\\s+ADD\\s+COLUMN\\s+" + ID
            + "\\s+(?:pg_catalog\\s*\\.\\s*)?(\"(?:bool|int2|int4|int8|text|jsonb)\"|bool|boolean|smallint|int2|int4|integer|int8|bigint|text|jsonb)");
    private static final Pattern ADD_TYPED = sql(ALTER + "\\s+ADD\\s+COLUMN\\s+" + ID
            + "\\s+(?:pg_catalog\\s*\\.\\s*)?(?:(?:\"nvarchar2\"|nvarchar2)\\s*\\(\\s*([1-9][0-9]{0,3})\\s*\\)"
            + "|(?:\"numeric\"|numeric)\\s*\\(\\s*([1-9][0-9]?)\\s*,\\s*([0-9]{1,2})\\s*\\)"
            + "|(?:\"timestamp\"|timestamp)(?:\\s+without\\s+time\\s+zone)?)");
    private static final Pattern DECIMAL_TYPE = Pattern.compile("numeric\\(([0-9]+),([0-9]+)\\)");
    private static final Map<String,String> ADD_TYPES = Map.ofEntries(
            Map.entry("bool","16"), Map.entry("boolean","16"), Map.entry("int2","21"),
            Map.entry("smallint","21"), Map.entry("int4","23"), Map.entry("integer","23"),
            Map.entry("int8","20"), Map.entry("bigint","20"), Map.entry("text","25"),
            Map.entry("varchar","1043"), Map.entry("jsonb","3802"));
    private static final Pattern NOT_NULL = sql(ALTER + "\\s+ALTER\\s+COLUMN\\s+" + ID + "\\s+SET\\s+NOT\\s+NULL");
    private static final Pattern INDEX = sql("CREATE\\s+UNIQUE\\s+INDEX\\s+" + ID + "\\s+ON\\s+" + TABLE
            + "\\s+USING\\s+(?:ubtree|btree)\\s*\\(\\s*" + ID + "\\s*\\)"
            + "(?:\\s+WITH\\s*\\(\\s*storage_type\\s*=\\s*USTORE\\s*\\))?");
    private static final Pattern DROP = sql(ALTER + "\\s+DROP\\s+CONSTRAINT\\s+" + ID);
    private static final String DROP_ID = "([a-z_][a-z0-9_]{0,62}|\"[a-z_][a-z0-9_]{0,62}\")";
    private static final Pattern DROP_COLUMN = sql("ALTER\\s+TABLE\\s+(?:ONLY\\s+)?" + DROP_ID + "\\s*\\.\\s*" + DROP_ID
            + "\\s+DROP\\s+COLUMN\\s+(?:IF\\s+EXISTS\\s+)?" + DROP_ID + "(?:\\s+RESTRICT)?");
    private static final String COMMENT_VALUE = "\\s+IS\\s+(?:NULL|'((?:[^'\\p{Cntrl}]|''){0,1024})')";
    private static final Pattern COMMENT = sql("COMMENT\\s+ON\\s+COLUMN\\s+" + TABLE + "\\s*\\.\\s*" + ID
            + COMMENT_VALUE);
    private static final Pattern TABLE_COMMENT = sql("COMMENT\\s+ON\\s+TABLE\\s+" + TABLE
            + COMMENT_VALUE);
    private static final String QUALIFIED_NAME = DROP_ID + "\\s*\\.\\s*" + DROP_ID;
    private static final Pattern RENAME_COLUMN = sql("ALTER\\s+TABLE\\s+(?:ONLY\\s+)?" + QUALIFIED_NAME
            + "\\s+RENAME\\s+COLUMN\\s+" + DROP_ID + "\\s+TO\\s+" + DROP_ID);
    private static final Pattern NULLABILITY = sql("ALTER\\s+TABLE\\s+(?:ONLY\\s+)?" + QUALIFIED_NAME
            + "\\s+ALTER\\s+(?:COLUMN\\s+)?" + DROP_ID + "\\s+(SET|DROP)\\s+NOT\\s+NULL");
    private static final Pattern CREATE_INDEX = sql("CREATE\\s+(UNIQUE\\s+)?INDEX\\s+" + DROP_ID
            + "\\s+ON\\s+" + QUALIFIED_NAME + "(?:\\s+USING\\s+(?:ubtree|btree))?\\s*\\(\\s*("
            + "(?:" + DROP_ID + ")(?:\\s*,\\s*(?:" + DROP_ID + ")){0,31})\\s*\\)"
            + "(?:\\s+WITH\\s*\\(\\s*storage_type\\s*=\\s*USTORE\\s*\\))?");
    private static final Pattern MODIFY_INDEX = sql("(DROP\\s+INDEX(?:\\s+IF\\s+EXISTS)?|ALTER\\s+INDEX|REINDEX\\s+INDEX)"
            + "\\s+" + QUALIFIED_NAME + "(?:\\s+RENAME\\s+TO\\s+" + DROP_ID + ")?(?:\\s+RESTRICT)?");
    private static final Pattern TRUNCATE_TABLE = sql("TRUNCATE\\s+(?:TABLE\\s+)?(?:ONLY\\s+)?"
            + QUALIFIED_NAME + "(?:\\s+CONTINUE\\s+IDENTITY)?(?:\\s+RESTRICT)?");
    private static final Pattern DROP_TABLE = sql("DROP\\s+TABLE\\s+(?:IF\\s+EXISTS\\s+)?" + QUALIFIED_NAME
            + "(?:\\s+RESTRICT)?");
    private static final Pattern ADD_INTEGER_DEFAULT = sql(ALTER + "\\s+ADD\\s+COLUMN\\s+" + ID
            + "\\s+(?:pg_catalog\\s*\\.\\s*)?(int2|smallint|int4|integer|int8|bigint)\\s+"
            + "(?:NOT\\s+NULL\\s+DEFAULT\\s+(-?[0-9]{1,19})|DEFAULT\\s+(-?[0-9]{1,19})\\s+NOT\\s+NULL)");
    private static final Pattern ALTER_INTEGER_DEFAULT = sql(ALTER + "\\s+ALTER\\s+(?:COLUMN\\s+)?" + ID
            + "\\s+(?:SET\\s+DEFAULT\\s+([+-]?[0-9]{1,19})|DROP\\s+DEFAULT)");
    private static final String VARCHAR = "(?:pg_catalog\\s*\\.\\s*)?(?:\"varchar\"|varchar|character\\s+varying)";
    private static final String WIDTH = "\\s*\\(\\s*([1-9][0-9]{0,3})\\s*\\)";
    static final Pattern ALTER_VARCHAR = sql(ALTER + "\\s+ALTER\\s+(?:COLUMN\\s+)?" + ID
            + "\\s+(?:SET\\s+DATA\\s+)?TYPE\\s+" + VARCHAR + WIDTH
            + "(?:\\s+USING(?:\\s+" + ID + "|\\s*\\(\\s*" + ID + "\\s*\\)"
            + "(?:\\s*::\\s*" + VARCHAR + WIDTH + ")?))?");
    private static final int MAX_BATCH_STATEMENTS = 32;
    private static final int MAX_ROWS = 10_000;

    public record DropRename(String from, String to, String tableComment, String columnComment) {}
    public record Addition(String column, String nullableType, int width, String comment) {}
    public record Change(String schema, String table, String baseColumn, String column, int width,
                         String index, String formerConstraint, String comment,
                         @JsonInclude(JsonInclude.Include.NON_NULL) String nullableType,
                         @JsonInclude(JsonInclude.Include.NON_NULL)
                         @com.fasterxml.jackson.databind.annotation.JsonSerialize(using=com.fasterxml.jackson.databind.ser.std.ToStringSerializer.class)
                         Long defaultInteger,
                         @JsonInclude(JsonInclude.Include.NON_NULL) ColumnDefault columnDefault,
                         @JsonInclude(JsonInclude.Include.NON_NULL) Boolean dropColumn,
                         @JsonInclude(JsonInclude.Include.NON_NULL) Action action,
                         @JsonInclude(JsonInclude.Include.NON_EMPTY) List<Widen> additionalWidths,
                         @JsonInclude(JsonInclude.Include.NON_EMPTY) List<Addition> additionalColumns,
                         @JsonInclude(JsonInclude.Include.NON_NULL) DropRename dropRename,
                         @JsonInclude(JsonInclude.Include.NON_NULL) ZeroFilteredIndex filteredIndex,
                         @JsonInclude(JsonInclude.Include.NON_NULL) String binaryConstraint,
                         @JsonInclude(JsonInclude.Include.NON_NULL) Integer constantOid) {
        public Change(String schema,String table,String baseColumn,String column,int width,String index,
                      String formerConstraint,String comment,String nullableType,Long defaultInteger,
                      ColumnDefault columnDefault,Boolean dropColumn,Action action,List<Widen> additionalWidths,
                      List<Addition> additionalColumns,DropRename dropRename,ZeroFilteredIndex filteredIndex,String binaryConstraint) {
            this(schema,table,baseColumn,column,width,index,formerConstraint,comment,nullableType,defaultInteger,
                    columnDefault,dropColumn,action,additionalWidths,additionalColumns,dropRename,filteredIndex,binaryConstraint,null);
        }
        public Change(String schema,String table,String baseColumn,String column,int width,String index,
                      String formerConstraint,String comment,String nullableType,Long defaultInteger,
                      ColumnDefault columnDefault,Boolean dropColumn,Action action,List<Widen> additionalWidths,
                      List<Addition> additionalColumns,DropRename dropRename) {
            this(schema,table,baseColumn,column,width,index,formerConstraint,comment,nullableType,defaultInteger,
                    columnDefault,dropColumn,action,additionalWidths,additionalColumns,dropRename,null,null);
        }
        public Change(String schema,String table,String baseColumn,String column,int width,String index,
                      String formerConstraint,String comment,String nullableType,Long defaultInteger,
                      ColumnDefault columnDefault,Boolean dropColumn,Action action,List<Widen> additionalWidths) {
            this(schema,table,baseColumn,column,width,index,formerConstraint,comment,nullableType,defaultInteger,
                    columnDefault,dropColumn,action,additionalWidths,List.of(),null);
        }
        public List<Addition> additions() {
            var result = new ArrayList<Addition>();
            result.add(new Addition(column,nullableType,width,comment));
            result.addAll(additionalColumns);
            return result;
        }
        Change withAdditions(List<Addition> columns) {
            return new Change(schema,table,baseColumn,column,width,index,formerConstraint,columns.getFirst().comment(),
                    nullableType,defaultInteger,columnDefault,dropColumn,action,additionalWidths,columns.subList(1,columns.size()),null);
        }
        public Change {
            additionalColumns = additionalColumns == null ? List.of() : List.copyOf(additionalColumns);
            additionalWidths = additionalWidths == null ? List.of() : List.copyOf(additionalWidths);
        }
        public List<Widen> widenings() {
            var result = new ArrayList<Widen>();
            result.add(new Widen(column,width,comment));
            result.addAll(additionalWidths);
            return result;
        }
        public Change(String schema, String table, String baseColumn, String column, int width,
                      String index, String formerConstraint, String comment, String nullableType,
                      Long defaultInteger, ColumnDefault columnDefault, Boolean dropColumn) {
            this(schema,table,baseColumn,column,width,index,formerConstraint,comment,nullableType,defaultInteger,
                    columnDefault,dropColumn,null,null);
        }
        public Change(String schema, String table, String baseColumn, String column, int width,
                      String index, String formerConstraint, String comment, String nullableType,
                      Long defaultInteger, ColumnDefault columnDefault) {
            this(schema,table,baseColumn,column,width,index,formerConstraint,comment,nullableType,defaultInteger,columnDefault,null);
        }
        public Change(String schema, String table, String baseColumn, String column, int width,
                      String index, String formerConstraint, String comment, String nullableType, Long defaultInteger) {
            this(schema,table,baseColumn,column,width,index,formerConstraint,comment,nullableType,defaultInteger,null);
        }
        public Change(String schema, String table, String baseColumn, String column, int width,
                      String index, String formerConstraint, String comment, String nullableType) {
            this(schema,table,baseColumn,column,width,index,formerConstraint,comment,nullableType,null);
        }
        public boolean automaticAddition() {
            return action==null && filteredIndex==null && binaryConstraint==null && dropRename==null && index==null
                    && (constantAddition() && comment!=null
                        || nullableAddition() && additions().stream().allMatch(c -> c.comment()!=null));
        }
        public boolean nullableAddition() { return nullableType != null; }
        public boolean constantAddition() { return defaultInteger != null; }
        public boolean varcharTypeChange() { return width > 0 && baseColumn == null && !nullableAddition(); }
        public boolean columnRemoval() { return Boolean.TRUE.equals(dropColumn); }
        public boolean pairedIndex() {
            return action!=null && (action.kind()==ActionKind.INDEX_REPLACE || action.kind()==ActionKind.INDEX_AFTER_CONSTRAINT);
        }
        Change withComment(String value) {
            return new Change(schema,table,baseColumn,column,width,index,formerConstraint,value,nullableType,defaultInteger,columnDefault,dropColumn,action,additionalWidths,
                    additionalColumns,dropRename,filteredIndex,binaryConstraint,constantOid);
        }
    }
    public record Widen(String column, int width, String comment) {}
    public enum ActionKind { COLUMN_RENAME, COLUMN_COMMENT, COLUMN_SET_NOT_NULL, COLUMN_DROP_NOT_NULL,
        TABLE_COMMENT, TABLE_TRUNCATE, TABLE_RENAME, TABLE_DROP,
        INDEX_CREATE, INDEX_DROP, INDEX_RENAME, INDEX_REBUILD, INDEX_REPLACE, INDEX_AFTER_CONSTRAINT }
    public record ColumnNote(String column, String value) {}
    public record Action(ActionKind kind, String name, String replacement, List<String> columns, boolean unique,
                         @JsonInclude(JsonInclude.Include.NON_EMPTY) List<ColumnNote> additionalNotes) {
        public Action(ActionKind kind, String name, String replacement, List<String> columns, boolean unique) {
            this(kind,name,replacement,columns,unique,List.of());
        }
        public Action {
            additionalNotes = additionalNotes == null ? List.of() : List.copyOf(additionalNotes);
            if (!additionalNotes.isEmpty() && kind != ActionKind.COLUMN_COMMENT) throw rejected("BATCH_UNSUPPORTED");
        }
    }

    public static JdbcTargetSchemaChanges.IndexChange targetIndex(Change change) {
        if (change.action() == null) return null;
        var action = change.action();
        return switch (action.kind()) {
            case INDEX_REPLACE, INDEX_AFTER_CONSTRAINT -> new JdbcTargetSchemaChanges.IndexChange(
                    action.name(),action.columns(),false,false,null);
            case INDEX_CREATE, INDEX_DROP, INDEX_RENAME -> new JdbcTargetSchemaChanges.IndexChange(action.name(),
                    action.columns(), action.unique(), action.kind() == ActionKind.INDEX_DROP, action.replacement());
            default -> null;
        };
    }

    public static LifecycleChange targetLifecycle(Change change) {
        if (change.action() == null) return null;
        var action = change.action();
        return switch (action.kind()) {
            case COLUMN_RENAME -> new LifecycleChange(Alteration.COLUMN_RENAME, change.column(), action.replacement());
            case COLUMN_SET_NOT_NULL -> new LifecycleChange(Alteration.COLUMN_SET_NOT_NULL, change.column(), null);
            case COLUMN_DROP_NOT_NULL -> new LifecycleChange(Alteration.COLUMN_DROP_NOT_NULL, change.column(), null);
            case COLUMN_COMMENT, TABLE_COMMENT -> new LifecycleChange(Alteration.COMMENT, change.column(), change.comment());
            case TABLE_TRUNCATE -> new LifecycleChange(Alteration.TABLE_TRUNCATE, null, null);
            case TABLE_DROP -> new LifecycleChange(Alteration.TABLE_DROP, null, null);
            case TABLE_RENAME -> new LifecycleChange(Alteration.TABLE_RENAME, null, action.replacement());
            case INDEX_REBUILD -> new LifecycleChange(Alteration.INDEX_REBUILD, action.name(), null);
            default -> null;
        };
    }

    private static Change action(String schema, String table, String column, String comment, ActionKind kind,
                                 String name, String replacement, List<String> columns, boolean unique) {
        return new Change(schema,table,null,column,0,null,null,comment,null,null,null,null,
                new Action(kind,name,replacement,columns,unique),null);
    }
    public record ColumnDefault(@JsonInclude(JsonInclude.Include.NON_NULL) String integerValue) {
        public ColumnDefault {
            if (integerValue != null && !Long.toString(Long.parseLong(integerValue)).equals(integerValue))
                throw rejected("BATCH_UNSUPPORTED");
        }
    }
    public record Rows(int count, String digest) {}
    public record Transition(Change change, TableSchema before, TableSchema after,
                             SourcePosition position, Rows rows, String transactionDigest) {}

    public record ColumnChange(Change change, TableSchema before, TableSchema after) {}
    public record HistoricalBatch(List<ColumnChange> columns, SourcePosition position, String transactionDigest, String intervalDigest) {
        // Empty only for a proven comment-only transaction outside the subscription.
        public boolean outsideScope() { return columns.isEmpty(); }
    }

    private GaussDbDdlBatch() {}

    public static boolean supports(GaussDbCaptureSettings config) {
        return GaussDbCdcSource.centralizedB(config.slot()) ? config.fullAndIncremental()
                : config.jdbcHistoricalStart();
    }

    public static Transition inspect(GaussDbCaptureSettings config, String generation, SourcePosition checkpoint,
                                     List<TableSchema> history) throws Exception {
        require(config.fullAndIncremental() && GaussDbCdcSource.centralizedB(config.slot()),"BATCH_UNSUPPORTED");
        try (var source = new GaussDbCdcSource(config, generation); var db = source.connect()) {
            source.requireIdentity(db);
            var slot = source.slot(db);
            long cut = source.lsn(checkpoint);
            var commit = readBoundary(config,slot,cut);
            var change = parse(commit);
            if (change.nullableAddition())
                require(slot.noSelectedRowsAtDdl(cut,commit,config.maxTransactionRows()),"ROW_STREAM_UNVERIFIED");
            var old = history.stream().filter(t -> change.schema().equals(t.database) && change.table().equals(t.name))
                    .findFirst().orElseThrow(() -> rejected("TABLE_NOT_CAPTURED"));
            var catalog = source.discover();
            var after = catalog.stream().filter(t -> old.id.equals(t.id)).findFirst()
                    .orElseThrow(() -> rejected("CATALOG_CHANGED"));
            verifyCatalog(history, catalog, old, after, change);

            GaussDbSnapshotSource.beginReadOnlySnapshot(db);
            source.verifySnapshotSchema(db, after);
            var rows = rows(db, quote(change.schema()) + "." + quote(change.table()), old.primaryKey.getFirst(), change, true);
            db.rollback();
            return new Transition(change, old, after, approvedPosition(source.position(commit.lsn()),commit),
                    rows, commit.digest());
        }
    }

    /**
     * Derive the schema at the retained DDL boundary from the recorded schema and the original transaction.
     * A live catalog read can include later DDL, including changes to other columns on the same table.
     */
    public static HistoricalBatch inspectHistoricalBatch(GaussDbCaptureSettings config, String generation, SourcePosition checkpoint,
                                                     List<TableSchema> history, boolean manual, java.util.function.BiConsumer<String,Integer> progress, Runnable authorize) throws Exception {
        require(supports(config),"PROFILE_UNSUPPORTED");
        if (!GaussDbCdcSource.coordinator(config.slot())) progress.accept("READ_DDL",0);
        try (var source = new GaussDbCdcSource(config,generation); var db = source.connect()) {
            source.requireIdentity(db);
            long cut = source.lsn(checkpoint);
            var scope = source.replayScope(history);
            boolean coordinator = GaussDbCdcSource.coordinator(config.slot());
            var slot = coordinator ? null : source.slot(db);
            var proof = coordinator ? source.coordinatorDdl(db,cut,manual,progress,authorize) : null;
            var commit = coordinator ? proof.ddl() : readBoundary(config,slot,cut);
            boolean outside = outsideCaptureScope(commit,scope);
            var changes = outside ? List.<Change>of() : historicalChanges(commit,scope,history);
            if (!outside && changes.isEmpty()) {
                require(!coordinator,"BATCH_UNSUPPORTED");
                return null;
            }
            if (proof!=null && proof.intervalDigest()!=null)
                require(allowedInterval(manual,outside,changes),"ROW_XID_MISMATCH");
            if (slot != null) require(slot.noSelectedRowsAtDdl(cut,commit,config.maxTransactionRows()),"ROW_STREAM_UNVERIFIED");
            var columns = historicalTransitions(changes,history);
            // SQL-slot capture rechecks the boundary and journals an empty transaction on restart.
            // The CN resumes at the verified CSN and checks its digest if the plugin repeats it.
            var resume = outside && !coordinator ? checkpoint : approvedPosition(source.position(commit.lsn()),commit);
            return new HistoricalBatch(columns,resume,commit.digest(),coordinator ? proof.intervalDigest() : null);
        }
    }

    static boolean allowedInterval(boolean manual, boolean outside, List<Change> changes) {
        if (outside) return !manual && changes.isEmpty();
        if (changes.isEmpty()) return false;
        // An automatic interval must consist entirely of supported additions.
        // Keep composite index/constraint operations and destructive DDL under review.
        if (!manual) return changes.stream().allMatch(Change::automaticAddition);
        // A CN can assign distinct XIDs to the DDL and filtered row streams.
        // Require an explicit review, a reproduced interval and a comment per added column.
        if (changes.stream().allMatch(Change::nullableAddition)
                && changes.stream().flatMap(c -> c.additions().stream()).allMatch(column ->
                    column.comment()!=null && ("varchar".equals(column.nullableType()) || "int4".equals(column.nullableType()))))
            return true;
        if (changes.size()==2 && changes.stream().allMatch(c -> c.binaryConstraint()!=null)) return true;
        if (changes.size()!=1) return false;
        var change = changes.getFirst();
        return change.filteredIndex()!=null || change.dropRename()!=null || change.nullableAddition() && "jsonb".equals(change.nullableType())
                && change.additions().size()==1 && change.comment()!=null;
    }

    static SourcePosition approvedPosition(SourcePosition position, GaussDbSqlDecoding.DdlCommit commit) {
        var payload = new TreeMap<>(position.getPayload());
        payload.put("approvedDdl",commit.digest());
        return new SourcePosition(position.getFormatVersion(),position.getSourceType(),position.getSourceId(),payload);
    }

    static List<ColumnChange> historicalTransitions(List<Change> changes, List<TableSchema> history) {
        var columns = new ArrayList<ColumnChange>();
        for (var change : changes) {
            var before = history.stream().filter(t -> !droppedTable(t) && change.schema().equals(t.database) && change.table().equals(t.name))
                    .findFirst().orElseThrow(() -> rejected("TABLE_NOT_CAPTURED"));
            require("GAUSSDB".equals(before.sourceEngine) && before.primaryKey.size()==1, "CATALOG_CHANGED");
            var after = Codec.decode(Codec.encode(before),TableSchema.class);
            if (change.action()!=null && change.action().kind()==ActionKind.TABLE_RENAME)
                require(history.stream().noneMatch(t -> t.database.equals(before.database) && t.name.equals(change.action().replacement())),
                        "TABLE_RENAME_SCOPE_CONFLICT");
            if (change.action() != null) applyAction(after,change);
            else if (change.columnDefault() != null) verifyIntegerDefault(before,change);
            else if (change.varcharTypeChange()) {
                for (var widening : change.widenings()) setVarcharWidth(after,widening);
            }
            else if (change.columnRemoval()) {
                removeColumn(after,change.column());
                var rename = change.dropRename();
                if (rename!=null) applyAction(after,action(change.schema(),change.table(),rename.from(),null,
                        ActionKind.COLUMN_RENAME,null,rename.to(),List.of(),false));
            }
            else if (change.nullableAddition()) change.additions().forEach(column -> appendNullableColumn(after,column));
            else appendConstantColumn(after,change);
            if (change.binaryConstraint()!=null)
                require(after.columns.get(after.column(change.column())).type==TableSchema.Type.INT64,"CATALOG_CHANGED");
            if (change.filteredIndex()!=null) {
                var index=change.filteredIndex();
                require(before.indexes.stream().noneMatch(i -> index.name().equals(i.name)), "CATALOG_CHANGED");
                var names=after.columns.stream().map(c -> c.name).toList();
                require(names.containsAll(index.columns()) && names.contains(index.flag()), "CATALOG_CHANGED");
                var type=after.columns.get(after.column(index.flag())).type;
                require(type==TableSchema.Type.INT64 || type==TableSchema.Type.DECIMAL, "CATALOG_CHANGED");
                // A partial index must never be projected as an ordinary full-table index.
                var entry=new TableSchema.Index();
                entry.name=index.name();
                entry.columns.addAll(index.columns());
                entry.method="btree";
                entry.expression=index.flag()+" = 0";
                after.indexes.add(entry);
            }
            // The GaussDB capture schema models row images. The target default itself is verified
            // against the PostgreSQL catalog, and the schema version fences the migration receipt.
            after.version = Math.addExact(before.version,1);
            after.validate();
            columns.add(new ColumnChange(change,before,after));
        }
        return List.copyOf(columns);
    }

    private static void applyAction(TableSchema table, Change change) {
        var action = change.action();
        switch (action.kind()) {
            case COLUMN_RENAME -> {
                var column = table.columns.get(table.column(change.column()));
                require(!table.primaryKey.contains(column.name) && !table.identityKey.contains(column.name)
                        && table.indexes.stream().noneMatch(i -> i.columns.contains(column.name) || i.expression != null)
                        && column.generationKind == null && table.columns.stream().noneMatch(c -> c.name.equals(action.replacement())),
                        "COLUMN_RENAME_DEPENDENCY_UNSUPPORTED");
                for (String prefix : List.of("pg.oid.","pg.modifier.")) {
                    String value = table.properties.remove(prefix+column.name);
                    if (value != null) table.properties.put(prefix+action.replacement(),value);
                }
                column.name = action.replacement();
            }
            case COLUMN_COMMENT -> {
                table.column(change.column());
                for (var note : action.additionalNotes()) table.column(note.column());
            }
            case COLUMN_SET_NOT_NULL, COLUMN_DROP_NOT_NULL -> {
                var column = table.columns.get(table.column(change.column()));
                require(column.generationKind==null && !table.primaryKey.contains(column.name)
                        && !table.identityKey.contains(column.name),"COLUMN_NULLABILITY_UNSUPPORTED");
                column.nullable = action.kind()==ActionKind.COLUMN_DROP_NOT_NULL;
            }
            case INDEX_CREATE, INDEX_REPLACE, INDEX_AFTER_CONSTRAINT -> {
                require(table.indexes.stream().noneMatch(index -> action.name().equals(index.name)), "CATALOG_CHANGED");
                action.columns().forEach(table::column);
                var index = new TableSchema.Index();
                index.method = "btree";
                index.name = action.name();
                index.unique = action.unique();
                index.columns.addAll(action.columns());
                table.indexes.add(index);
            }
            case INDEX_DROP, INDEX_RENAME, INDEX_REBUILD -> {
                var existing = table.indexes.stream().filter(index -> action.name().equals(index.name)).findFirst()
                        .orElseThrow(() -> rejected("INDEX_NOT_TRACKED"));
                require(!existing.primary && existing.expression == null, "INDEX_NOT_TRACKED");
                if (action.kind() == ActionKind.INDEX_DROP) table.indexes.remove(existing);
                if (action.kind() == ActionKind.INDEX_RENAME) {
                    require(table.indexes.stream().noneMatch(index -> action.replacement().equals(index.name)), "CATALOG_CHANGED");
                    existing.name = action.replacement();
                }
            }
            case TABLE_RENAME -> {
                table.properties.putIfAbsent(ORIGINAL_TABLE,table.name);
                table.properties.put(PREVIOUS_TABLE,table.name);
                table.name = action.replacement();
            }
            case TABLE_DROP -> table.properties.put(DROPPED_TABLE,"true");
            case TABLE_COMMENT, TABLE_TRUNCATE -> { /* The logical row shape is unchanged. */ }
        }
    }

    static boolean droppedTable(TableSchema table) {
        return "true".equals(table.properties.get(DROPPED_TABLE));
    }

    private static void appendNullableColumn(TableSchema after, Addition change) {
        require(after.columns.stream().noneMatch(col -> change.column().equals(col.name)), "CATALOG_CHANGED");
        var added = new TableSchema.Column();
        added.name = change.column();
        var numeric = DECIMAL_TYPE.matcher(change.nullableType());
        int oid,modifier;
        if (numeric.matches()) {
            oid=1700;
            modifier=4+(Integer.parseInt(numeric.group(1))<<16)+Integer.parseInt(numeric.group(2));
        } else {
            oid = switch (change.nullableType()) {
                case "timestamp" -> 1114;
                case "nvarchar2" -> 3969;
                default -> Integer.parseInt(ADD_TYPES.get(change.nullableType()));
            };
            modifier = oid == 1043 || oid == 3969 ? change.width()+4 : -1;
        }
        added.sourceType = Integer.toString(oid);
        if (oid == 1043 || oid == 3969) {
            added.sourceType = oid == 3969 ? "GAUSSDB_VARCHAR_CHARACTER_LENGTH" : "GAUSSDB_VARCHAR_BYTE_LENGTH";
            added.type = TableSchema.Type.STRING;
            added.length = change.width();
        } else PostgresFamilySql.configureType(added,oid,modifier);
        after.properties.put("pg.oid."+added.name,Integer.toString(oid));
        after.properties.put("pg.modifier."+added.name,Integer.toString(modifier));
        after.columns.add(added);
    }

    private static void appendConstantColumn(TableSchema after, Change change) {
        require(after.columns.stream().noneMatch(col -> change.column().equals(col.name)), "CATALOG_CHANGED");
        var added = new TableSchema.Column();
        added.name = change.column();
        // Older journal records used bigint unless paired with a binary check.
        int oid=change.constantOid()!=null ? change.constantOid() : change.binaryConstraint()!=null ? 21 : 20;
        added.sourceType = Integer.toString(oid);
        added.nullable = false;
        PostgresFamilySql.configureType(added,oid,-1);
        after.properties.put("pg.oid."+added.name,added.sourceType);
        after.properties.put("pg.modifier."+added.name,"-1");
        after.columns.add(added);
    }

    private static void removeColumn(TableSchema table, String name) {
        var column = table.columns.stream().filter(candidate -> candidate.name.equals(name))
                .findFirst().orElseThrow(() -> rejected("CATALOG_CHANGED"));
        require(column.generationKind == null && !table.primaryKey.contains(name) && !table.identityKey.contains(name)
                && table.indexes.stream().noneMatch(index -> index.columns.contains(name) || index.expression != null),
                "DROP_COLUMN_DEPENDENCY_UNSUPPORTED");
        table.columns.remove(column);
        table.properties.remove("pg.oid."+name);
        table.properties.remove("pg.modifier."+name);
    }

    private static void verifyIntegerDefault(TableSchema before, Change change) {
        var column = before.columns.stream().filter(candidate -> candidate.name.equals(change.column()))
                .findFirst().orElseThrow(() -> rejected("CATALOG_CHANGED"));
        String oid = before.properties.getOrDefault("pg.oid."+column.name,"");
        require(column.type == TableSchema.Type.INT64 && column.generationKind == null
                && List.of("20","21","23").contains(oid), "DEFAULT_TYPE_UNSUPPORTED");
        String literal = change.columnDefault().integerValue();
        if (literal == null) return;
        long value = Long.parseLong(literal);
        require(switch (oid) {
            case "21" -> value >= Short.MIN_VALUE && value <= Short.MAX_VALUE;
            case "23" -> value >= Integer.MIN_VALUE && value <= Integer.MAX_VALUE;
            default -> true;
        }, "DEFAULT_TYPE_UNSUPPORTED");
    }

    private static void setVarcharWidth(TableSchema after, Widen change) {
        var column = after.columns.stream().filter(candidate -> candidate.name.equals(change.column()))
                .findFirst().orElseThrow(() -> rejected("CATALOG_CHANGED"));
        require(column.type == TableSchema.Type.STRING && column.generationKind == null
                && "GAUSSDB_VARCHAR_BYTE_LENGTH".equals(column.sourceType)
                && "1043".equals(after.properties.get("pg.oid."+column.name))
                && Long.toString(column.length+4).equals(after.properties.get("pg.modifier."+column.name))
                && column.length > 0 && column.length <= change.width(), "VARCHAR_WIDENING_UNSUPPORTED");
        column.length = change.width();
        after.properties.put("pg.modifier."+column.name,Integer.toString(change.width()+4));
    }

    static List<Change> historicalChanges(GaussDbSqlDecoding.DdlCommit commit, Map<String,List<String>> tables) throws Exception {
        return historicalChanges(commit,tables,List.of());
    }

    // Adjacency only identifies a candidate. The replay ledger must attest the old index before planning.
    private static Change pairIndex(Change create,String statement,List<TableSchema> history) {
        var index = MODIFY_INDEX.matcher(statement);
        var constraint = DROP.matcher(statement);
        String old;
        ActionKind kind;
        if (index.matches() && index.group(1).matches("(?i)DROP\\s+INDEX") && index.group(4)==null
                && create.schema().equals(unquote(index.group(2)))) {
            old = unquote(index.group(3));
            kind = ActionKind.INDEX_REPLACE;
        } else if (constraint.matches() && create.schema().equals(constraint.group(1))
                && create.table().equals(constraint.group(2))) {
            old = constraint.group(3);
            kind = ActionKind.INDEX_AFTER_CONSTRAINT;
        } else return null;
        var next = create.action();
        if (old.equals(next.name()) || history.stream().anyMatch(t -> create.schema().equals(t.database)
                && t.indexes.stream().anyMatch(i -> old.equals(i.name)))) return null;
        return action(create.schema(),create.table(),next.columns().getFirst(),null,kind,next.name(),old,next.columns(),false);
    }

    private static final Pattern ADD_BINARY = sql(ALTER+"\\s+ADD\\s+COLUMN\\s+"+ID
            +"\\s+pg_catalog\\.int2\\s+NOT\\s+NULL\\s+DEFAULT\\s+0");
    private static final Pattern BINARY_CHECK = sql(ALTER+"\\s+ADD\\s+CONSTRAINT\\s+"+ID
            +"\\s+CHECK\\s*\\(\\("+ID+"\\s+OPERATOR\\(pg_catalog\\.=\\)\\s+ANY\\s*\\(ARRAY\\[0,\\s*1\\]\\)\\)\\)");

    private static List<Change> checkedPair(GaussDbSqlDecoding.DdlCommit commit,Map<String,List<String>> scope) throws Exception {
        if (commit.frames().size()!=5) return List.of();
        var statements=new ArrayList<String>();
        for (var frame:commit.frames()) {
            String text=Codec.JSON.readTree(frame.data()).path("TDDL").asText();
            if (text.length()>8192) return List.of();
            statements.add(text);
        }
        var add=ADD_BINARY.matcher(statements.getFirst());
        if (!add.matches()) return List.of();
        var result=new ArrayList<Change>();
        for (int i=0;i<2;i++) {
            var check=BINARY_CHECK.matcher(statements.get(i+2));
            var note=COMMENT.matcher(statements.get(i==0?1:4));
            if (!check.matches() || !note.matches() || note.group(4)==null) return List.of();
            String schema=check.group(1),table=check.group(2),name=check.group(3),column=check.group(4);
            if (!ordinaryIdentifier(schema,table,column) || !name.matches(ID) || excludedTable(scope,schema,table)
                    || !schema.equals(add.group(1)) || !column.equals(add.group(3)) || (i==0)!=table.equals(add.group(2))
                    || !schema.equals(note.group(1)) || !table.equals(note.group(2)) || !column.equals(note.group(3))) return List.of();
            var action=i==0?null:new Action(ActionKind.COLUMN_COMMENT,null,null,List.of(),false);
            result.add(new Change(schema,table,null,column,0,null,null,commentValue(note.group(4)),null,
                    i==0?0L:null,null,null,action,null,null,null,null,name));
        }
        return List.copyOf(result);
    }

    private static final Pattern FILTERED_INDEX = sql("CREATE\\s+INDEX\\s+" + ID + "\\s+ON\\s+" + TABLE
            + "\\s+USING\\s+btree\\s*\\(\\s*([a-z_][a-z0-9_]{0,62}(?:\\s*,\\s*[a-z_][a-z0-9_]{0,62}){0,31})\\s*\\)"
            + "\\s+WHERE\\s*\\(\\s*" + ID + "\\s+OPERATOR\\(pg_catalog\\.=\\)\\s+0\\s*\\)");

    private static Change filteredAddition(GaussDbSqlDecoding.DdlCommit commit, Map<String,List<String>> scope) throws Exception {
        if (commit.frames().size()!=3) return null;
        var sql=new ArrayList<String>();
        for (var frame:commit.frames()) {
            String text=Codec.JSON.readTree(frame.data()).path("TDDL").asText();
            if (text.length()>8192) return null;
            sql.add(text);
        }
        var add=ADD_TYPED.matcher(sql.get(0));
        var note=COMMENT.matcher(sql.get(1));
        var index=FILTERED_INDEX.matcher(sql.get(2));
        if (!add.matches() || add.group(4)==null || !note.matches() || note.group(4)==null || !index.matches()) return null;
        String schema=add.group(1), table=add.group(2), column=add.group(3);
        int width=Integer.parseInt(add.group(4));
        var keys=List.of(index.group(4).split("\\s*,\\s*"));
        if (width>4000 || !ordinaryIdentifier(schema,table,column) || excludedTable(scope,schema,table)
                || !schema.equals(note.group(1)) || !table.equals(note.group(2)) || !column.equals(note.group(3))
                || !schema.equals(index.group(2)) || !table.equals(index.group(3)) || !keys.getFirst().equals(column)
                || !index.group(1).matches(ID) || !index.group(5).matches(ID) || keys.stream().distinct().count()!=keys.size()
                || keys.stream().anyMatch(key -> !key.matches(ID))) return null;
        return new Change(schema,table,null,column,width,null,null,commentValue(note.group(4)),"nvarchar2",
                null,null,null,null,null,null,null,new ZeroFilteredIndex(index.group(1),keys,index.group(5)),null);
    }

    private static Change dropRename(GaussDbSqlDecoding.DdlCommit commit, Map<String,List<String>> scope) throws Exception {
        if (commit.frames().size()!=4) return null;
        var statements = new ArrayList<String>();
        for (var frame : commit.frames()) {
            String sql = Codec.JSON.readTree(frame.data()).path("TDDL").asText();
            if (sql.length()>8192) return null;
            statements.add(sql);
        }
        var drop = DROP_COLUMN.matcher(statements.get(0));
        var rename = RENAME_COLUMN.matcher(statements.get(1));
        var tableNote = TABLE_COMMENT.matcher(statements.get(2));
        var columnNote = COMMENT.matcher(statements.get(3));
        if (!drop.matches() || !rename.matches() || !tableNote.matches() || !columnNote.matches()) return null;
        String schema=unquote(drop.group(1)), table=unquote(drop.group(2)), column=unquote(drop.group(3));
        String from=unquote(rename.group(3)), to=unquote(rename.group(4));
        if (excludedTable(scope,schema,table) || !ordinaryIdentifier(schema,table,column)
                || !ordinaryIdentifier(schema,from,to) || column.equals(from) || column.equals(to)
                || from.equals(to) || !to.equals(columnNote.group(3))) return null;
        for (var part : List.of(rename,tableNote,columnNote))
            if (!schema.equals(unquote(part.group(1))) || !table.equals(unquote(part.group(2)))) return null;
        var pair = new DropRename(from,to,commentValue(tableNote.group(3)),commentValue(columnNote.group(4)));
        return new Change(schema,table,null,column,0,null,null,null,null,null,null,true,null,null,null,pair);
    }

    static List<Change> historicalChanges(GaussDbSqlDecoding.DdlCommit commit, Map<String,List<String>> tables,
                                           List<TableSchema> history) throws Exception {
        if (commit.mixed() || commit.frames().isEmpty() || commit.frames().size()>MAX_BATCH_STATEMENTS) return List.of();
        var checked=checkedPair(commit,tables);
        if (!checked.isEmpty()) return checked;
        var filtered = filteredAddition(commit,tables);
        if (filtered!=null) return List.of(filtered);
        var compound = dropRename(commit,tables);
        if (compound!=null) return List.of(compound);
        var changes = new TreeMap<String,Change>();
        Change pendingIndex = null;
        for (var frame : commit.frames()) {
            String statement = Codec.JSON.readTree(frame.data()).path("TDDL").asText();
            if (statement.length() > 8192) return List.of();
            if (pendingIndex != null) {
                var paired = pairIndex(pendingIndex,statement,history);
                pendingIndex = null;
                if (paired != null) {
                    changes.put(paired.schema()+"."+paired.table(),paired);
                    continue;
                }
            }
            var simple = multiColumnAddition(statement);
            if (simple == null) simple = simpleAction(statement,history);
            if (simple == null && (ADD.matcher(statement).matches() || ADD_SCALAR.matcher(statement).matches()))
                simple = parseNullableAddition(statement);
            if (simple == null) {
                var typed = ADD_TYPED.matcher(statement);
                if (typed.matches()) {
                    int width = typed.group(4)==null ? 0 : Integer.parseInt(typed.group(4));
                    if (width>4000) return List.of();
                    String type = width>0 ? "nvarchar2" : "timestamp";
                    if (typed.group(5)!=null) {
                        int precision=Integer.parseInt(typed.group(5)), scale=Integer.parseInt(typed.group(6));
                        if (precision>38 || scale>precision) return List.of();
                        type="numeric("+precision+","+scale+")";
                    }
                    simple=new Change(typed.group(1),typed.group(2),null,typed.group(3),width,null,null,null,type);
                }
            }
            if (simple != null) {
                if (!ordinaryIdentifier(simple.schema(),simple.table(),simple.column()==null ? simple.table() : simple.column()))
                    return List.of();
                if (excludedTable(tables,simple.schema(),simple.table())) continue;
                if (simple.action()!=null && simple.action().kind()==ActionKind.INDEX_CREATE
                        && !simple.action().unique() && simple.action().columns().size()==1) pendingIndex = simple;
                String key=simple.schema()+"."+simple.table();
                var previous=changes.putIfAbsent(key,simple);
                if (previous!=null) {
                    if (!previous.nullableAddition() || !simple.nullableAddition()) return List.of();
                    var columns=previous.additions();
                    columns.addAll(simple.additions());
                    if (columns.size()>MAX_BATCH_STATEMENTS
                            || columns.stream().map(Addition::column).distinct().count()!=columns.size()) return List.of();
                    changes.put(key,previous.withAdditions(columns));
                }
                continue;
            }
            var add = ADD_INTEGER_DEFAULT.matcher(statement);
            if (add.matches() && ordinaryIdentifier(add.group(1),add.group(2),add.group(3))) {
                Long value;
                try { value = Long.valueOf(add.group(5) == null ? add.group(6) : add.group(5)); }
                catch (NumberFormatException range) { return List.of(); }
                int oid = Integer.parseInt(ADD_TYPES.get(add.group(4).toLowerCase(java.util.Locale.ROOT)));
                if ((oid == 21 && value != value.shortValue()) || (oid == 23 && value != value.intValue())) return List.of();
                var change = new Change(add.group(1),add.group(2),null,add.group(3),0,null,null,null,null,value,
                        null,null,null,null,null,null,null,null,oid == 20 ? null : oid);
                if (changes.putIfAbsent(change.schema()+"."+change.table(),change)!=null) return List.of();
                continue;
            }
            var alter = ALTER_INTEGER_DEFAULT.matcher(statement);
            if (alter.matches() && ordinaryIdentifier(alter.group(1),alter.group(2),alter.group(3))) {
                String value;
                try { value = alter.group(4) == null ? null : Long.toString(Long.parseLong(alter.group(4))); }
                catch (NumberFormatException range) { return List.of(); }
                var change = new Change(alter.group(1),alter.group(2),null,alter.group(3),0,null,null,null,null,
                        null,new ColumnDefault(value));
                if (changes.putIfAbsent(change.schema()+"."+change.table(),change)!=null) return List.of();
                continue;
            }
            var varchar = ALTER_VARCHAR.matcher(statement);
            if (varchar.matches() && ordinaryIdentifier(varchar.group(1),varchar.group(2),varchar.group(3))) {
                int width = Integer.parseInt(varchar.group(4));
                String column = varchar.group(3);
                String usingColumn = varchar.group(5) != null ? varchar.group(5) : varchar.group(6);
                String castWidth = varchar.group(7);
                if (width > 4000 || usingColumn != null && !column.equals(usingColumn)
                        || castWidth != null && !varchar.group(4).equals(castWidth)) return List.of();
                var change = new Change(varchar.group(1),varchar.group(2),null,varchar.group(3),width,null,null,null,null);
                String key = change.schema()+"."+change.table();
                var first = changes.putIfAbsent(key,change);
                if (first != null) {
                    // One schema version and one target receipt per relation in this transaction.
                    if (!first.varcharTypeChange() || first.widenings().stream().anyMatch(w -> w.column().equals(column)))
                        return List.of();
                    var more = new ArrayList<>(first.additionalWidths());
                    more.add(new Widen(column,width,null));
                    changes.put(key,new Change(first.schema(),first.table(),null,first.column(),first.width(),
                            null,null,first.comment(),null,null,null,null,null,more));
                }
                continue;
            }
            var drop = DROP_COLUMN.matcher(statement);
            if (drop.matches()) {
                String schema = drop.group(1).replace("\"",""), table = drop.group(2).replace("\"","");
                String column = drop.group(3).replace("\"","");
                if (!ordinaryIdentifier(schema,table,column)) return List.of();
                var change = new Change(schema,table,null,column,0,null,null,null,null,null,null,true);
                if (changes.putIfAbsent(schema+"."+table,change)!=null) return List.of();
                continue;
            }
            var comment = COMMENT.matcher(statement);
            if (!comment.matches()) {
                var operation = GaussDbLogicalDdl.classify(GaussDbLogicalDdl.Format.TDDL,statement);
                if (operation.kind()==GaussDbLogicalDdl.Kind.TABLE
                        && (operation.operation()==GaussDbLogicalDdl.Operation.CREATE
                        || operation.operation()==GaussDbLogicalDdl.Operation.SELECT_INTO))
                    throw rejected("TABLE_CREATE_BASELINE_REQUIRED");
                return List.of();
            }
            if (excludedTable(tables,comment.group(1),comment.group(2))) continue;
            String table = comment.group(1)+"."+comment.group(2);
            var change = changes.get(table);
            String value = commentValue(comment.group(4));
            if (change==null) {
                changes.put(table,action(comment.group(1),comment.group(2),comment.group(3),value,
                        ActionKind.COLUMN_COMMENT,null,null,List.of(),false));
                continue;
            }
            if (change.action()!=null && change.action().kind()==ActionKind.COLUMN_COMMENT
                    && change.binaryConstraint()==null) {
                String column=comment.group(3);
                var notes=new ArrayList<>(change.action().additionalNotes());
                if (column.equals(change.column()) || notes.stream().anyMatch(n -> column.equals(n.column()))) return List.of();
                notes.add(new ColumnNote(column,value));
                var action=new Action(ActionKind.COLUMN_COMMENT,null,null,List.of(),false,notes);
                changes.put(table,new Change(change.schema(),change.table(),null,change.column(),0,null,null,
                        change.comment(),null,null,null,null,action,null));
                continue;
            }
            if (change.nullableAddition()) {
                var columns=change.additions();
                int index=0;
                while (index<columns.size() && !columns.get(index).column().equals(comment.group(3))) index++;
                if (value==null || index==columns.size() || columns.get(index).comment()!=null) return List.of();
                var col=columns.get(index);
                columns.set(index,new Addition(col.column(),col.nullableType(),col.width(),value));
                changes.put(table,change.withAdditions(columns));
                continue;
            }
            if ((!change.constantAddition() && !change.pairedIndex() && !change.varcharTypeChange())
                    || change.comment()!=null || value==null || !change.column().equals(comment.group(3))) return List.of();
            changes.put(table,change.withComment(value));
        }
        return List.copyOf(changes.values());
    }

    private static Change simpleAction(String ddl, List<TableSchema> history) {
        var rename = RENAME_COLUMN.matcher(ddl);
        if (rename.matches()) return action(unquote(rename.group(1)),unquote(rename.group(2)),unquote(rename.group(3)),
                null,ActionKind.COLUMN_RENAME,null,unquote(rename.group(4)),List.of(),false);
        var nullability = NULLABILITY.matcher(ddl);
        if (nullability.matches()) return action(unquote(nullability.group(1)),unquote(nullability.group(2)),
                unquote(nullability.group(3)),null,"SET".equalsIgnoreCase(nullability.group(4))
                        ? ActionKind.COLUMN_SET_NOT_NULL : ActionKind.COLUMN_DROP_NOT_NULL,null,null,List.of(),false);
        var tableComment = TABLE_COMMENT.matcher(ddl);
        if (tableComment.matches()) return action(tableComment.group(1),tableComment.group(2),null,
                commentValue(tableComment.group(3)),ActionKind.TABLE_COMMENT,null,null,List.of(),false);
        var truncate = TRUNCATE_TABLE.matcher(ddl);
        if (truncate.matches()) return action(unquote(truncate.group(1)),unquote(truncate.group(2)),null,null,
                ActionKind.TABLE_TRUNCATE,null,null,List.of(),false);
        var renamed = GaussDbLogicalDdl.RENAME_TABLE.matcher(ddl);
        if (renamed.matches()) return action(unquote(renamed.group(1)),unquote(renamed.group(2)),null,null,
                ActionKind.TABLE_RENAME,null,unquote(renamed.group(3)),List.of(),false);
        var dropped = DROP_TABLE.matcher(ddl);
        if (dropped.matches()) return action(unquote(dropped.group(1)),unquote(dropped.group(2)),null,null,
                ActionKind.TABLE_DROP,null,null,List.of(),false);
        var index = CREATE_INDEX.matcher(ddl);
        if (index.matches()) {
            var columns = java.util.Arrays.stream(index.group(5).split(",")).map(s -> unquote(s.strip())).toList();
            if (Set.copyOf(columns).size() != columns.size()) return null;
            return action(unquote(index.group(3)),unquote(index.group(4)),null,null,ActionKind.INDEX_CREATE,
                    unquote(index.group(2)),null,columns,index.group(1)!=null);
        }
        var alter = MODIFY_INDEX.matcher(ddl);
        if (!alter.matches()) return null;
        String operation = alter.group(1).toUpperCase(Locale.ROOT), name = unquote(alter.group(3));
        String schema = unquote(alter.group(2)), replacement = unquote(alter.group(4));
        ActionKind kind = operation.startsWith("ALTER") ? ActionKind.INDEX_RENAME
                : operation.startsWith("DROP") ? ActionKind.INDEX_DROP : ActionKind.INDEX_REBUILD;
        if ((kind==ActionKind.INDEX_RENAME) != (replacement!=null)) return null;
        var matching = history.stream().filter(table -> !droppedTable(table) && schema.equals(table.database)
                && table.indexes.stream().anyMatch(candidate -> name.equals(candidate.name))).toList();
        if (matching.size()!=1) throw rejected("INDEX_NOT_TRACKED");
        return action(schema,matching.getFirst().name,null,null,kind,name,replacement,List.of(),false);
    }

    private static String unquote(String name) { return name == null ? null : name.replace("\"",""); }

    private static String commentValue(String value) { return value == null ? null : value.replace("''","'"); }

    private static boolean ordinaryIdentifier(String schema, String table, String column) {
        return schema.matches(ID) && table.matches(ID) && column.matches(ID);
    }

    private static boolean excludedTable(Map<String,List<String>> tables, String schema, String table) {
        return !tables.isEmpty() && schema.matches(ID) && table.matches(ID)
                && !tables.getOrDefault(schema,List.of()).contains(table);
    }

    static boolean outsideCaptureScope(GaussDbSqlDecoding.DdlCommit commit, Map<String, List<String>> tables) {
        if (tables.isEmpty() || commit.mixed() || commit.frames().isEmpty()) return false;
        for (var frame : commit.frames()) {
            String statement;
            try { statement = Codec.JSON.readTree(frame.data()).path("TDDL").asText(); }
            catch (java.io.IOException invalid) { return false; }
            if (statement.length() > 8192) return false;
            var comment = COMMENT.matcher(statement);
            if (!comment.matches()) {
                comment = TABLE_COMMENT.matcher(statement);
                if (!comment.matches()) return false;
            }
            String schema = comment.group(1), table = comment.group(2);
            if (!excludedTable(tables,schema,table)) return false;
        }
        return true;
    }

    public static GaussDbLogicalDdl.Observation observeBoundary(GaussDbCaptureSettings config, String generation,
                                                       SourcePosition checkpoint, List<TableSchema> history) throws Exception {
        try (var source = new GaussDbCdcSource(config,generation); var db = source.connect()) {
            source.requireIdentity(db);
            source.replayScope(history);
            long cut = source.lsn(checkpoint);
            require(!GaussDbCdcSource.coordinator(config.slot()),"PROFILE_UNSUPPORTED");
            return GaussDbLogicalDdl.observe(readBoundary(config,source.slot(db),cut));
        }
    }

    private static GaussDbSqlDecoding.DdlCommit readBoundary(GaussDbCaptureSettings config, GaussDbCdcSlot slot,
                                                             long cut) throws Exception {
        require(slot.claim() == cut, "SOURCE_CUT_CHANGED");
        var commit = firstDdl(slot.peek(config.maxTransactionRows()),cut,config.maxTransactionRows(),
                GaussDbCdcSource.centralizedB(config.slot()));
        require(slot.confirmed() == cut, "SOURCE_CUT_CHANGED");
        return commit;
    }

    static GaussDbSqlDecoding.DdlCommit firstDdl(List<GaussDbSqlDecoding.Frame> frames, long cut, int maximum) throws Exception {
        return firstDdl(frames,cut,maximum,true);
    }

    private static GaussDbSqlDecoding.DdlCommit firstDdl(List<GaussDbSqlDecoding.Frame> frames, long cut, int maximum,
                                                        boolean nativeText) throws Exception {
        try {
            GaussDbSqlDecoding.apply(frames, cut, cut, maximum, nativeText,
                    transaction -> { throw rejected("SOURCE_CUT_CHANGED"); },
                    position -> { throw rejected("SOURCE_CUT_CHANGED"); });
        } catch (GaussDbSqlDecoding.DdlBlocked blocked) {
            return blocked.commit();
        }
        throw rejected("SOURCE_DDL_UNAVAILABLE");
    }

    static Change parse(GaussDbSqlDecoding.DdlCommit commit) throws Exception {
        require(!commit.mixed() && (commit.frames().size() == 1 || commit.frames().size() == 5), "BATCH_UNSUPPORTED");
        String[] statements = new String[commit.frames().size()];
        for (int i = 0; i < statements.length; i++) {
            statements[i] = Codec.JSON.readTree(commit.frames().get(i).data()).path("TDDL").asText();
            require(statements[i].length() <= 8192, "BATCH_UNSUPPORTED");
        }
        if (statements.length == 1) return parseNullableAddition(statements[0]);
        var add = ADD.matcher(statements[0]);
        var notNull = NOT_NULL.matcher(statements[1]);
        var index = INDEX.matcher(statements[2]);
        var drop = DROP.matcher(statements[3]);
        var comment = COMMENT.matcher(statements[4]);
        require(add.matches() && notNull.matches() && index.matches() && drop.matches() && comment.matches(),
                "BATCH_UNSUPPORTED");
        String schema = add.group(1), table = add.group(2), column = add.group(3);
        require(schema.equals(notNull.group(1)) && table.equals(notNull.group(2)) && column.equals(notNull.group(3))
                && schema.equals(index.group(2)) && table.equals(index.group(3)) && column.equals(index.group(4))
                && schema.equals(drop.group(1)) && table.equals(drop.group(2))
                && schema.equals(comment.group(1)) && table.equals(comment.group(2)) && column.equals(comment.group(3))
                && column.endsWith("_lower") && column.length() > "_lower".length(), "BATCH_UNSUPPORTED");
        String base = column.substring(0, column.length() - "_lower".length());
        require(base.matches(ID) && schema.matches(ID) && table.matches(ID) && column.matches(ID)
                && index.group(1).matches(ID) && drop.group(3).matches(ID)
                && !index.group(1).equals(drop.group(3)), "BATCH_UNSUPPORTED");
        return new Change(schema, table, base, column, Integer.parseInt(add.group(4)),
                index.group(1), drop.group(3), comment.group(4).replace("''","'"),null);
    }

    private static final Pattern MULTI_ADD = Pattern.compile("\\s*" + ALTER + "\\s+(ADD\\s+COLUMN\\s+[^;]+)\\s*;?\\s*",
            Pattern.CASE_INSENSITIVE);

    // Only the simple ADD grammars below have no embedded commas or SQL expressions.
    private static Change multiColumnAddition(String statement) {
        if (statement.indexOf(',')<0) return null;
        var alter = MULTI_ADD.matcher(statement);
        if (!alter.matches()) return null;
        String prefix = "ALTER TABLE "+alter.group(1)+"."+alter.group(2)+" ";
        String[] clauses = alter.group(3).split(",",-1);
        if (clauses.length>MAX_BATCH_STATEMENTS) return null;
        var names = new HashSet<String>();
        var columns = new ArrayList<Addition>();
        Change first = null;
        for (String clause : clauses) {
            String sql = prefix+clause;
            if (!ADD.matcher(sql).matches() && !ADD_SCALAR.matcher(sql).matches()) return null;
            var change = parseNullableAddition(sql);
            if (!ordinaryIdentifier(change.schema(),change.table(),change.column()) || !names.add(change.column())) return null;
            if (first==null) first=change;
            columns.addAll(change.additions());
        }
        return first.withAdditions(columns);
    }

    private static Change parseNullableAddition(String statement) {
        var varchar = ADD.matcher(statement);
        if (varchar.matches()) {
            int width = Integer.parseInt(varchar.group(4));
            require(width <= 4000, "BATCH_UNSUPPORTED");
            return new Change(varchar.group(1),varchar.group(2),null,varchar.group(3),width,null,null,null,"varchar");
        }
        var scalar = ADD_SCALAR.matcher(statement);
        require(scalar.matches(), "BATCH_UNSUPPORTED");
        return new Change(scalar.group(1),scalar.group(2),null,scalar.group(3),0,null,null,null,
                scalar.group(4).replace("\"","").toLowerCase(Locale.ROOT));
    }

    static void verifyCatalog(List<TableSchema> history, List<TableSchema> catalog, TableSchema before,
                              TableSchema after, Change change) {
        require(history.size() == catalog.size() && before.primaryKey.size() == 1, "CATALOG_CHANGED");
        var original = new TreeMap<String, TableSchema>();
        history.forEach(table -> original.put(table.id, table));
        for (var live : catalog) {
            var old = original.remove(live.id);
            require(old != null, "CATALOG_CHANGED");
            live.version = old.version;
            if (!live.id.equals(before.id)) require(Codec.encode(old).equals(Codec.encode(live)), "CATALOG_CHANGED");
        }
        require(original.isEmpty() && after.columns.size() == before.columns.size()+1, "CATALOG_CHANGED");
        var previous = Codec.decode(Codec.encode(after),TableSchema.class);
        var added = previous.columns.removeLast();
        previous.properties.remove("pg.oid."+change.column());
        previous.properties.remove("pg.modifier."+change.column());
        require(Codec.encode(before).equals(Codec.encode(previous))
                && added.name.equals(change.column()) && added.nullable == change.nullableAddition()
                && added.generationKind == null && added.defaultExpression == null, "CATALOG_CHANGED");
        if (change.nullableAddition()) {
            String modifier = change.width() > 0 ? Integer.toString(change.width()+4) : "-1";
            require(ADD_TYPES.get(change.nullableType()).equals(after.properties.get("pg.oid."+change.column()))
                    && modifier.equals(after.properties.get("pg.modifier."+change.column())), "CATALOG_CHANGED");
        } else {
            var base = before.columns.stream().filter(c -> change.baseColumn().equals(c.name)).findFirst()
                    .orElseThrow(() -> rejected("CATALOG_CHANGED"));
            require(added.type == TableSchema.Type.STRING
                && "GAUSSDB_VARCHAR_BYTE_LENGTH".equals(added.sourceType)
                && base.type == TableSchema.Type.STRING
                && Integer.toString(change.width()+4).equals(after.properties.get("pg.modifier."+change.column())),
                "CATALOG_CHANGED");
        }
        after.version = Math.addExact(before.version,1);
    }

    /** Copies neither source rows nor SQL into the plan. Exact primary keys, values and expected backfill are hashed. */
    public static Rows rows(Connection db, String relation, String primaryKey, Change change, boolean added) throws Exception {
        if (change.nullableAddition() || change.constantAddition()) return additionRows(db,relation,primaryKey,change,added);
        var observed = new TreeMap<String,List<String>>();
        var folded = new HashSet<String>();
        try (var query = db.createStatement()) {
            query.setMaxRows(MAX_ROWS + 1);
            query.setQueryTimeout(10);
            try (var rows = query.executeQuery("SELECT " + quote(primaryKey) + "," + quote(change.baseColumn())
                    + (added ? "," + quote(change.column()) : "") + " FROM " + relation)) {
                while (rows.next()) {
                    String id = rows.getString(1), base = rows.getString(2);
                    require(id != null && id.length() <= 128 && base != null && base.length() <= change.width()
                                    && base.chars().allMatch(ch -> ch > 0 && ch < 128)
                                    && observed.size() < MAX_ROWS,
                            "BACKFILL_UNVERIFIED");
                    String value = base.toLowerCase(Locale.ROOT);
                    require((!added || value.equals(rows.getString(3))) && folded.add(value)
                            && observed.put(id,List.of(base,value)) == null, "BACKFILL_UNVERIFIED");
                }
            }
        }
        return new Rows(observed.size(), Codec.sha256(Codec.encode(observed)));
    }

    // The checked pair is replayed only on PostgreSQL. A cursor over the ordered integer
    // primary key gives constant-memory evidence, including every row beyond the small-plan cap.
    private static Rows checkedRows(Connection db,String relation,String primaryKey,Change change,boolean added) throws Exception {
        require(!db.getAutoCommit() && Long.valueOf(0).equals(change.defaultInteger()),"BACKFILL_UNVERIFIED");
        String key=quote(primaryKey);
        String value=added?", "+quote(change.column())+" IS NOT DISTINCT FROM 0":"";
        var digest=java.security.MessageDigest.getInstance("SHA-256");
        var bytes=java.nio.ByteBuffer.allocate(Long.BYTES);
        int count=0;
        long previous=0;
        try (var query=db.createStatement(java.sql.ResultSet.TYPE_FORWARD_ONLY,java.sql.ResultSet.CONCUR_READ_ONLY)) {
            query.setFetchSize(4096);
            query.setQueryTimeout(30);
            try (var rows=query.executeQuery("SELECT "+key+value+" FROM "+relation+" ORDER BY "+key)) {
                int type=rows.getMetaData().getColumnType(1);
                require(type==java.sql.Types.BIGINT || type==java.sql.Types.INTEGER || type==java.sql.Types.SMALLINT,
                        "BACKFILL_UNVERIFIED");
                while (rows.next()) {
                    long id=rows.getLong(1);
                    require(!rows.wasNull() && (count==0 || id>previous) && (!added || rows.getBoolean(2)),
                            "BACKFILL_UNVERIFIED");
                    digest.update(bytes.putLong(0,id).array());
                    previous=id;
                    count=Math.incrementExact(count);
                }
            }
        }
        return new Rows(count,java.util.HexFormat.of().formatHex(digest.digest()));
    }

    private static Rows additionRows(Connection db, String relation, String primaryKey, Change change, boolean added) throws Exception {
        if (change.binaryConstraint()!=null) return checkedRows(db,relation,primaryKey,change,added);
        String column = quote(change.column());
        String expected = change.nullableAddition() ? column+" IS NULL" : column+" IS NOT DISTINCT FROM ("+change.defaultInteger()+")::bigint";
        var keys = new java.util.TreeSet<String>();
        try (var query = db.createStatement()) {
            query.setMaxRows(MAX_ROWS+1);
            query.setQueryTimeout(10);
            try (var rows = query.executeQuery("SELECT "+quote(primaryKey)
                    +(added ? ","+expected : "")+" FROM "+relation)) {
                while (rows.next()) {
                    String key = rows.getString(1);
                    require(key != null && key.length() <= 128 && keys.size() < MAX_ROWS
                            && keys.add(key) && (!added || rows.getBoolean(2)), "BACKFILL_UNVERIFIED");
                }
            }
        }
        return new Rows(keys.size(),Codec.sha256(Codec.encode(keys)));
    }

    private static Pattern sql(String text) { return Pattern.compile("\\s*" + text + "\\s*;?\\s*", Pattern.CASE_INSENSITIVE); }

    private static String quote(String identifier) { return PgIdentifier.quote(identifier); }

    private static void require(boolean condition, String reason) {
        if (!condition) throw rejected(reason);
    }

    private static IllegalStateException rejected(String reason) {
        return new IllegalStateException("GAUSSDB_DDL_" + reason);
    }
}
