package io.github.rivomesh;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.github.rivomesh.api.SourcePosition;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.TableSchema;

import java.sql.Connection;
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
    private static final Pattern COMMENT = sql("COMMENT\\s+ON\\s+COLUMN\\s+" + TABLE + "\\s*\\.\\s*" + ID
            + "\\s+IS\\s+'((?:[^'\\p{Cntrl}]|''){0,1024})'");
    private static final Pattern TABLE_COMMENT = sql("COMMENT\\s+ON\\s+TABLE\\s+" + TABLE
            + "\\s+IS\\s+(?:NULL|'(?:[^'\\p{Cntrl}]|''){0,1024}')");
    private static final int MAX_ROWS = 10_000;

    public record Change(String schema, String table, String baseColumn, String column, int width,
                         String index, String formerConstraint, String comment,
                         @JsonInclude(JsonInclude.Include.NON_NULL) String nullableType) {
        public boolean nullableAddition() { return nullableType != null; }
    }
    public record Rows(int count, String digest) {}
    public record Transition(Change change, TableSchema before, TableSchema after,
                             SourcePosition position, Rows rows, String transactionDigest) {}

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
            if (!schema.matches(ID) || !table.matches(ID)
                    || tables.getOrDefault(schema,List.of()).contains(table)) return false;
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
        if (change.nullableAddition()) return nullableRows(db,relation,primaryKey,change.column(),added);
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

    private static Rows nullableRows(Connection db, String relation, String primaryKey, String column, boolean added) throws Exception {
        var keys = new java.util.TreeSet<String>();
        try (var query = db.createStatement()) {
            query.setMaxRows(MAX_ROWS+1);
            query.setQueryTimeout(10);
            try (var rows = query.executeQuery("SELECT "+quote(primaryKey)
                    +(added ? ","+quote(column)+" IS NULL" : "")+" FROM "+relation)) {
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
