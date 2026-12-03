package io.github.rivomesh;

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
import java.util.TreeMap;
import java.util.regex.Pattern;

/** Proves portable schema changes against the retained commit and the current table catalog. */
public final class GaussDbDdlBatch {
    private static final String ID = "([a-z_][a-z0-9_]{0,62})";
    private static final String TABLE = ID + "\\s*\\.\\s*" + ID;
    private static final String ALTER = "ALTER\\s+TABLE\\s+" + TABLE;
    private static final Pattern ADD = sql(ALTER + "\\s+ADD\\s+COLUMN\\s+" + ID
            + "\\s+(?:pg_catalog\\s*\\.\\s*)?(?:\"varchar\"|varchar|character\\s+varying)\\s*\\(\\s*([1-9][0-9]{0,3})\\s*\\)");
    private static final Pattern ADD_SCALAR = sql(ALTER + "\\s+ADD\\s+COLUMN\\s+" + ID
            + "\\s+(?:pg_catalog\\s*\\.\\s*)?(\"(?:bool|int2|int4|int8|text)\"|bool|boolean|smallint|int2|int4|integer|int8|bigint|text)");
    private static final Map<String,String> ADD_TYPES = Map.of(
            "bool","16","boolean","16","int2","21","smallint","21","int4","23",
            "integer","23","int8","20","bigint","20","text","25","varchar","1043");
    private static final Pattern NOT_NULL = sql(ALTER + "\\s+ALTER\\s+COLUMN\\s+" + ID + "\\s+SET\\s+NOT\\s+NULL");
    private static final Pattern INDEX = sql("CREATE\\s+UNIQUE\\s+INDEX\\s+" + ID + "\\s+ON\\s+" + TABLE
            + "\\s+USING\\s+(?:ubtree|btree)\\s*\\(\\s*" + ID + "\\s*\\)"
            + "(?:\\s+WITH\\s*\\(\\s*storage_type\\s*=\\s*USTORE\\s*\\))?");
    private static final Pattern DROP = sql(ALTER + "\\s+DROP\\s+CONSTRAINT\\s+" + ID);
    private static final String DROP_ID = "([a-z_][a-z0-9_]{0,62}|\"[a-z_][a-z0-9_]{0,62}\")";
    private static final Pattern DROP_COLUMN = sql("ALTER\\s+TABLE\\s+(?:ONLY\\s+)?" + DROP_ID + "\\s*\\.\\s*" + DROP_ID
            + "\\s+DROP\\s+COLUMN\\s+(?:IF\\s+EXISTS\\s+)?" + DROP_ID + "(?:\\s+RESTRICT)?");
    private static final Pattern COMMENT = sql("COMMENT\\s+ON\\s+COLUMN\\s+" + TABLE + "\\s*\\.\\s*" + ID
            + "\\s+IS\\s+'((?:[^'\\p{Cntrl}]|''){0,1024})'");
    private static final Pattern TABLE_COMMENT = sql("COMMENT\\s+ON\\s+TABLE\\s+" + TABLE
            + "\\s+IS\\s+(?:NULL|'(?:[^'\\p{Cntrl}]|''){0,1024}')");
    private static final Pattern ADD_BIGINT_DEFAULT = sql(ALTER + "\\s+ADD\\s+COLUMN\\s+" + ID
            + "\\s+(?:pg_catalog\\s*\\.\\s*)?(?:int8|bigint)\\s+"
            + "(?:NOT\\s+NULL\\s+DEFAULT\\s+(-?[0-9]{1,19})|DEFAULT\\s+(-?[0-9]{1,19})\\s+NOT\\s+NULL)");
    private static final Pattern ALTER_INTEGER_DEFAULT = sql(ALTER + "\\s+ALTER\\s+(?:COLUMN\\s+)?" + ID
            + "\\s+(?:SET\\s+DEFAULT\\s+([+-]?[0-9]{1,19})|DROP\\s+DEFAULT)");
    private static final String VARCHAR = "(?:pg_catalog\\s*\\.\\s*)?(?:\"varchar\"|varchar|character\\s+varying)";
    private static final String WIDTH = "\\s*\\(\\s*([1-9][0-9]{0,3})\\s*\\)";
    private static final Pattern ALTER_VARCHAR = sql(ALTER + "\\s+ALTER\\s+(?:COLUMN\\s+)?" + ID
            + "\\s+(?:SET\\s+DATA\\s+)?TYPE\\s+" + VARCHAR + WIDTH
            + "(?:\\s+USING\\s*\\(\\s*" + ID + "\\s*\\)\\s*::\\s*" + VARCHAR + WIDTH + ")?");
    private static final int MAX_BATCH_STATEMENTS = 32;
    private static final int MAX_ROWS = 10_000;

    public record Change(String schema, String table, String baseColumn, String column, int width,
                         String index, String formerConstraint, String comment,
                         @JsonInclude(JsonInclude.Include.NON_NULL) String nullableType,
                         @JsonInclude(JsonInclude.Include.NON_NULL)
                         @com.fasterxml.jackson.databind.annotation.JsonSerialize(using=com.fasterxml.jackson.databind.ser.std.ToStringSerializer.class)
                         Long defaultInteger,
                         @JsonInclude(JsonInclude.Include.NON_NULL) ColumnDefault columnDefault,
                         @JsonInclude(JsonInclude.Include.NON_NULL) Boolean dropColumn) {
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
        public boolean nullableAddition() { return nullableType != null; }
        public boolean constantAddition() { return defaultInteger != null; }
        public boolean varcharWidening() { return width > 0 && baseColumn == null && !nullableAddition(); }
        public boolean columnRemoval() { return Boolean.TRUE.equals(dropColumn); }
        Change withComment(String value) {
            return new Change(schema,table,baseColumn,column,width,index,formerConstraint,value,nullableType,defaultInteger,columnDefault,dropColumn);
        }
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
    public record HistoricalBatch(List<ColumnChange> columns, SourcePosition position, String transactionDigest) {}

    private GaussDbDdlBatch() {}

    public static boolean supports(PipelineConfig config) {
        return config.gaussDbFullAndIncremental() && GaussDbCdcSource.centralizedB(config.source);
    }

    public static Transition inspect(PipelineConfig config, String generation, SourcePosition checkpoint,
                                     List<TableSchema> history) throws Exception {
        require(supports(config),"PROFILE_UNSUPPORTED");
        try (var source = new GaussDbCdcSource(config, generation); var db = source.connect()) {
            source.requireIdentity(db);
            var slot = source.slot(db);
            long cut = source.lsn(checkpoint);
            var commit = readBoundary(config,slot,cut);
            var change = parse(commit);
            if (change.nullableAddition())
                require(slot.noSelectedRowsAtDdl(cut,commit,config.maxTransactionRows),"ROW_STREAM_UNVERIFIED");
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
            String transaction = commit.digest();
            var position = source.position(commit.lsn());
            var payload = new TreeMap<>(position.getPayload());
            payload.put("approvedDdl", transaction);
            return new Transition(change, old, after, new SourcePosition(position.getFormatVersion(),
                    position.getSourceType(), position.getSourceId(), payload), rows, transaction);
        }
    }

    /**
     * Derive the schema at the retained DDL boundary from the recorded schema and the original transaction.
     * A live catalog read can include later DDL, including changes to other columns on the same table.
     */
    public static HistoricalBatch inspectHistoricalBatch(PipelineConfig config, String generation, SourcePosition checkpoint,
                                                     List<TableSchema> history) throws Exception {
        require(supports(config),"PROFILE_UNSUPPORTED");
        try (var source = new GaussDbCdcSource(config,generation); var db = source.connect()) {
            source.requireIdentity(db);
            var slot = source.slot(db);
            long cut = source.lsn(checkpoint);
            var commit = readBoundary(config,slot,cut);
            var changes = historicalChanges(commit,config.sourceTables);
            if (changes.isEmpty()) return null;
            require(slot.noSelectedRowsAtDdl(cut,commit,config.maxTransactionRows),"ROW_STREAM_UNVERIFIED");
            var columns = historicalTransitions(changes,history);
            var position = source.position(commit.lsn());
            var payload = new TreeMap<>(position.getPayload());
            payload.put("approvedDdl",commit.digest());
            return new HistoricalBatch(columns,new SourcePosition(position.getFormatVersion(),position.getSourceType(),
                    position.getSourceId(),payload),commit.digest());
        }
    }

    static List<ColumnChange> historicalTransitions(List<Change> changes, List<TableSchema> history) {
        var columns = new ArrayList<ColumnChange>();
        for (var change : changes) {
            var before = history.stream().filter(t -> change.schema().equals(t.database) && change.table().equals(t.name))
                    .findFirst().orElseThrow(() -> rejected("TABLE_NOT_CAPTURED"));
            require("GAUSSDB".equals(before.sourceEngine) && before.primaryKey.size()==1, "CATALOG_CHANGED");
            var after = Codec.decode(Codec.encode(before),TableSchema.class);
            if (change.columnDefault() != null) verifyIntegerDefault(before,change);
            else if (change.varcharWidening()) widenVarchar(after,change);
            else if (change.columnRemoval()) removeColumn(after,change.column());
            else appendConstantColumn(after,change);
            // The GaussDB capture schema models row images. The target default itself is verified
            // against the PostgreSQL catalog, and the schema version fences the migration receipt.
            after.version = Math.addExact(before.version,1);
            after.validate();
            columns.add(new ColumnChange(change,before,after));
        }
        return List.copyOf(columns);
    }

    private static void appendConstantColumn(TableSchema after, Change change) {
        require(after.columns.stream().noneMatch(col -> change.column().equals(col.name)), "CATALOG_CHANGED");
        var added = new TableSchema.Column();
        added.name = change.column();
        added.sourceType = "20";
        added.nullable = false;
        PostgresqlCdcSource.configureType(added,20,-1);
        after.properties.put("pg.oid."+added.name,"20");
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

    private static void widenVarchar(TableSchema after, Change change) {
        var column = after.columns.stream().filter(candidate -> candidate.name.equals(change.column()))
                .findFirst().orElseThrow(() -> rejected("CATALOG_CHANGED"));
        require(column.type == TableSchema.Type.STRING && column.generationKind == null
                && "GAUSSDB_VARCHAR_BYTE_LENGTH".equals(column.sourceType)
                && "1043".equals(after.properties.get("pg.oid."+column.name))
                && Long.toString(column.length+4).equals(after.properties.get("pg.modifier."+column.name))
                && column.length > 0 && column.length < change.width(), "VARCHAR_WIDENING_UNSUPPORTED");
        column.length = change.width();
        after.properties.put("pg.modifier."+column.name,Integer.toString(change.width()+4));
    }

    static List<Change> historicalChanges(GaussDbSqlDecoding.DdlCommit commit, Map<String,List<String>> tables) throws Exception {
        if (commit.mixed() || commit.frames().isEmpty() || commit.frames().size()>MAX_BATCH_STATEMENTS) return List.of();
        var changes = new TreeMap<String,Change>();
        for (var frame : commit.frames()) {
            String statement = Codec.JSON.readTree(frame.data()).path("TDDL").asText();
            if (statement.length() > 8192) return List.of();
            var add = ADD_BIGINT_DEFAULT.matcher(statement);
            if (add.matches() && ordinaryIdentifier(add.group(1),add.group(2),add.group(3))) {
                Long value;
                try { value = Long.valueOf(add.group(4) == null ? add.group(5) : add.group(4)); }
                catch (NumberFormatException range) { return List.of(); }
                var change = new Change(add.group(1),add.group(2),null,add.group(3),0,null,null,null,null,value);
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
                if (width>4000 || varchar.group(5)!=null
                        && (!varchar.group(3).equals(varchar.group(5)) || !varchar.group(4).equals(varchar.group(6)))) return List.of();
                var change = new Change(varchar.group(1),varchar.group(2),null,varchar.group(3),width,null,null,null,null);
                if (changes.putIfAbsent(change.schema()+"."+change.table(),change)!=null) return List.of();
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
                var tableComment = TABLE_COMMENT.matcher(statement);
                if (tableComment.matches() && excludedTable(tables,tableComment.group(1),tableComment.group(2))) continue;
                return List.of();
            }
            if (excludedTable(tables,comment.group(1),comment.group(2))) continue;
            String table = comment.group(1)+"."+comment.group(2);
            var change = changes.get(table);
            if (change==null || (!change.constantAddition() && !change.varcharWidening()) || change.comment()!=null
                    || !change.column().equals(comment.group(3))) return List.of();
            changes.put(table,change.withComment(comment.group(4).replace("''","'")));
        }
        return List.copyOf(changes.values());
    }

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

    public static boolean nextDdlOutsideCaptureScope(PipelineConfig config, String generation,
                                                     SourcePosition checkpoint) throws Exception {
        require(supports(config),"PROFILE_UNSUPPORTED");
        try (var source = new GaussDbCdcSource(config,generation); var db = source.connect()) {
            source.requireIdentity(db);
            var slot = source.slot(db);
            long cut = source.lsn(checkpoint);
            var commit = readBoundary(config,slot,cut);
            return outsideCaptureScope(commit,config.sourceTables)
                    && slot.noSelectedRowsAtDdl(cut,commit,config.maxTransactionRows);
        }
    }

    static GaussDbLogicalDdl.Observation observeBoundary(PipelineConfig config, String generation,
                                                       SourcePosition checkpoint) throws Exception {
        try (var source = new GaussDbCdcSource(config,generation); var db = source.connect()) {
            source.requireIdentity(db);
            return GaussDbLogicalDdl.observe(readBoundary(config,source.slot(db),source.lsn(checkpoint)));
        }
    }

    private static GaussDbSqlDecoding.DdlCommit readBoundary(PipelineConfig config, GaussDbCdcSlot slot,
                                                             long cut) throws Exception {
        require(slot.claim() == cut, "SOURCE_CUT_CHANGED");
        var commit = firstDdl(slot.peek(config.maxTransactionRows),cut,config.maxTransactionRows);
        require(slot.confirmed() == cut, "SOURCE_CUT_CHANGED");
        return commit;
    }

    static GaussDbSqlDecoding.DdlCommit firstDdl(List<GaussDbSqlDecoding.Frame> frames, long cut, int maximum) throws Exception {
        try {
            GaussDbSqlDecoding.apply(frames, cut, cut, maximum, true,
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

    private static Rows additionRows(Connection db, String relation, String primaryKey, Change change, boolean added) throws Exception {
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

    private static String quote(String identifier) { return PostgresqlTargetProtocol.quote(identifier); }

    private static void require(boolean condition, String reason) {
        if (!condition) throw rejected(reason);
    }

    private static IllegalStateException rejected(String reason) {
        return new IllegalStateException("GAUSSDB_DDL_" + reason);
    }
}
