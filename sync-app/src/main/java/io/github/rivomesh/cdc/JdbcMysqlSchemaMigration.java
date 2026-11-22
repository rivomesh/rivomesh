package io.github.rivomesh.cdc;

import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.MysqlCdcSource;
import io.github.rivomesh.MysqlQueryEvidence;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.SourcePosition;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Pattern;

/** Reviewed MySQL column and secondary-index recovery on PostgreSQL journals and destinations. */
public final class JdbcMysqlSchemaMigration {
    private static final String IDENTIFIER = "[A-Za-z_][A-Za-z0-9_]{0,62}";
    private static final String TOKEN = "(?:`" + IDENTIFIER + "`|" + IDENTIFIER + ")";
    private static final String NAME = "(" + TOKEN + ")";
    private static final String ALTER = "\\A\\s*ALTER\\s+TABLE\\s+" + NAME + "(?:\\s*\\.\\s*" + NAME + ")?\\s+";
    private static final String END = "\\s*;?\\s*\\z";
    private static final Pattern ADD_COLUMN = Pattern.compile(
            ALTER + "ADD\\s+(?:COLUMN\\s+)?" + NAME + "\\s+(INT|BIGINT|JSON|DECIMAL)"
                    + "(?:\\s*\\(\\s*([0-9]{1,2})\\s*,\\s*([0-9]{1,2})\\s*\\))?(?:\\s+(UNSIGNED))?(?:\\s+NULL)?" + END,
            Pattern.CASE_INSENSITIVE);
    private static final Pattern ADD_INDEX = Pattern.compile(
            ALTER + "ADD\\s+(?:(UNIQUE)\\s+)?(?:INDEX|KEY)\\s+" + NAME + "\\s*\\(\\s*("
                    + TOKEN + "(?:\\s*,\\s*" + TOKEN + ")*)\\s*\\)" + END, Pattern.CASE_INSENSITIVE);
    private static final Pattern DROP_INDEX = Pattern.compile(
            ALTER + "DROP\\s+(?:INDEX|KEY)\\s+" + NAME + END, Pattern.CASE_INSENSITIVE);
    private static final Pattern RENAME_INDEX = Pattern.compile(
            ALTER + "RENAME\\s+(?:INDEX|KEY)\\s+" + NAME + "\\s+TO\\s+" + NAME + END,
            Pattern.CASE_INSENSITIVE);
    private static final int MAX_SQL_BYTES = 4096;
    private static final String LEDGER = "approved_mysql_ddl";
    private static final String INTENT = "approved_mysql_ddl_intent";
    public static final String MIGRATION_PENDING = "MYSQL_DDL_MIGRATION_PENDING";

    private JdbcMysqlSchemaMigration() {}

    private sealed interface Addition permits ColumnAddition,IndexAddition,IndexRemoval,IndexRename {
        String database();
        String table();
    }

    record ColumnAddition(String database, String table, String column, String mysqlType,
                          int precision, int scale, boolean unsigned) implements Addition {
        String declaration() {
            if(unsigned)return mysqlType+" unsigned";
            return precision == 0 ? mysqlType : mysqlType + "(" + precision + "," + scale + ")";
        }

        TableSchema.Type type() {
            if(unsigned)return TableSchema.Type.UINT64;
            return switch (mysqlType) {
                case "json" -> TableSchema.Type.JSON;
                case "decimal" -> TableSchema.Type.DECIMAL;
                default -> TableSchema.Type.INT64;
            };
        }
    }
    record IndexAddition(String database,String table,IndexChange index) implements Addition {}

    record IndexRemoval(String database,String table,String indexName) implements Addition {}

    record IndexRename(String database,String table,String indexName,String replacement) implements Addition {}

    public record IndexChange(String name,List<String> columns,boolean sourceUnique,
                              @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
                              boolean drop,
                              @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                              String renameTo) {}

    public record Destination(String relation, String nativeCutSha256,
                              @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                              IndexPolicy.Decision index,
                              @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                              IndexPolicy.Decision renamedIndex) {}

    public record Plan(String pipelineId, String fingerprint, String generation, long epoch,
                       long failureGeneration, long deliveredSequence, String snapshotId,
                       Map<String, Destination> destinations,
                       String database, String table,
                       @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                       String column, String sourceGtid, String evidenceSha256,
                       String checkpointBeforeSha256, String checkpointAfterSha256, String schemaBeforeSha256,
                       String schemaAfterSha256, int schemaVersion,
                       @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                       String mysqlType,
                       @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                       IndexChange index) {
        public String digest() { return Codec.sha256(Codec.encode(this)); }
    }

    public record Receipt(String requestId, String approvedSha256, Plan plan, long resumeGeneration) {}

    private record Intent(String requestId,Plan plan,TableSchema before,TableSchema after,SourcePosition positionAfter) {}

    private static Addition originalAddition(MysqlQueryEvidence evidence, byte[] sql) {
        if (sql.length != evidence.decodedSqlBytes() || !Codec.sha256(sql).equals(evidence.decodedSqlSha256()))
            throw new IllegalStateException("MYSQL_DDL_ORIGINAL_QUERY_MISMATCH");
        String query = new String(sql, StandardCharsets.UTF_8);
        var column=ADD_COLUMN.matcher(query);
        if (column.matches()) {
            String type = column.group(4).toLowerCase(java.util.Locale.ROOT);
            boolean decimal = "decimal".equals(type);
            boolean unsigned = column.group(7) != null;
            if (decimal != (column.group(5) != null) || unsigned && !"bigint".equals(type))
                throw new IllegalStateException("MYSQL_DDL_OPERATION_REQUIRES_PLAN");
            int precision = decimal ? Integer.parseInt(column.group(5)) : 0;
            int scale = decimal ? Integer.parseInt(column.group(6)) : 0;
            if (decimal && (precision < 1 || precision > 65 || scale > 30 || scale > precision))
                throw new IllegalStateException("MYSQL_DDL_OPERATION_REQUIRES_PLAN");
            return new ColumnAddition(database(evidence,column),table(column),identifier(column.group(3)),
                    type, precision, scale, unsigned);
        }
        var index=ADD_INDEX.matcher(query);
        if(index.matches()){
            List<String> columns=java.util.Arrays.stream(index.group(5).split(",")).map(String::strip)
                    .map(JdbcMysqlSchemaMigration::identifier).toList();
            return new IndexAddition(database(evidence,index),table(index),
                    new IndexChange(identifier(index.group(4)),columns,index.group(3)!=null,false,null));
        }
        var removal=DROP_INDEX.matcher(query);
        if(removal.matches())
            return new IndexRemoval(database(evidence,removal),table(removal),identifier(removal.group(3)));
        var rename=RENAME_INDEX.matcher(query);
        if(rename.matches())
            return new IndexRename(database(evidence,rename),table(rename),identifier(rename.group(3)),identifier(rename.group(4)));
        throw new IllegalStateException("MYSQL_DDL_OPERATION_REQUIRES_PLAN");
    }

    private static String database(MysqlQueryEvidence evidence,java.util.regex.Matcher parsed){
        String database=parsed.group(2)==null?evidence.defaultDatabase():identifier(parsed.group(1));
        if(database==null)throw new IllegalStateException("MYSQL_DDL_OPERATION_REQUIRES_PLAN");
        return database;
    }

    private static String table(java.util.regex.Matcher parsed){
        return identifier(parsed.group(2)==null?parsed.group(1):parsed.group(2));
    }

    private static String identifier(String name) {
        return name.startsWith("`") ? name.substring(1, name.length() - 1) : name;
    }

    static TableSchema approvedLayout(ColumnAddition addition, TableSchema old, TableSchema live) {
        if (old.primaryKey.isEmpty() || live.columns.size() != old.columns.size() + 1)
            throw new IllegalStateException("MYSQL_DDL_LAYOUT_REQUIRES_PLAN");
        TableSchema candidate = Codec.decode(Codec.encode(live), TableSchema.class);
        TableSchema.Column newColumn = candidate.columns.removeLast();
        String nativeType = candidate.properties.remove("mysql.type." + newColumn.name);
        candidate.version = old.version;
        boolean exactDecimal = addition.type() != TableSchema.Type.DECIMAL
                || (addition.declaration().equals(newColumn.sourceType)
                    && addition.precision() == newColumn.precision && addition.scale() == newColumn.scale);
        if (!addition.column().equals(newColumn.name) || !addition.mysqlType().equals(nativeType)
                || newColumn.type != addition.type() || !exactDecimal || !newColumn.nullable
                || newColumn.generationKind != null || newColumn.defaultExpression != null
                || !Codec.encode(old).equals(Codec.encode(candidate))) {
            throw new IllegalStateException("MYSQL_DDL_LAYOUT_REQUIRES_PLAN");
        }
        candidate.columns.add(newColumn);
        candidate.properties.put("mysql.type." + newColumn.name, nativeType);
        candidate.version = Math.addExact(old.version, 1);
        candidate.validate();
        return candidate;
    }

    private static TableSchema approvedIndex(IndexAddition addition,TableSchema old,TableSchema live){
        if(old.primaryKey.isEmpty()||live.indexes.size()!=old.indexes.size()+1)
            throw new IllegalStateException("MYSQL_DDL_LAYOUT_REQUIRES_PLAN");
        TableSchema candidate=Codec.decode(Codec.encode(live),TableSchema.class);
        var change=addition.index();
        TableSchema.Index added=candidate.indexes.stream().filter(index->change.name().equals(index.name)).findFirst()
                .orElseThrow(()->new IllegalStateException("MYSQL_DDL_INDEX_REQUIRES_PLAN"));
        if(added.primary||!"BTREE".equalsIgnoreCase(added.method)||added.unique!=change.sourceUnique()
                ||added.expression!=null||!change.columns().equals(added.columns)
                ||added.prefixLengths.stream().anyMatch(length->length!=0)||added.descending.contains(true))
            throw new IllegalStateException("MYSQL_DDL_INDEX_REQUIRES_PLAN");
        int ordinal=candidate.indexes.indexOf(added);
        candidate.indexes.remove(ordinal);
        candidate.version=old.version;
        if(!Codec.encode(old).equals(Codec.encode(candidate)))throw new IllegalStateException("MYSQL_DDL_LAYOUT_REQUIRES_PLAN");
        candidate.indexes.add(ordinal,added);
        candidate.version=Math.addExact(old.version,1);
        candidate.validate();
        return candidate;
    }

    private static TableSchema.Index reviewedSecondaryIndex(TableSchema before,String name){
        TableSchema.Index index=before.indexes.stream().filter(i->name.equals(i.name)).findFirst()
                .orElseThrow(()->new IllegalStateException("MYSQL_DDL_INDEX_REQUIRES_PLAN"));
        if(before.primaryKey.isEmpty()||index.primary||!"BTREE".equalsIgnoreCase(index.method)
                ||index.expression!=null||index.prefixLengths.stream().anyMatch(length->length!=0)||index.descending.contains(true))
            throw new IllegalStateException("MYSQL_DDL_INDEX_REQUIRES_PLAN");
        return index;
    }

    private static IndexChange removedIndex(TableSchema before,IndexRemoval removal){
        TableSchema.Index index=reviewedSecondaryIndex(before,removal.indexName());
        return new IndexChange(index.name,List.copyOf(index.columns),index.unique,true,null);
    }

    private static TableSchema approvedRename(IndexRename rename,TableSchema before,TableSchema live){
        reviewedSecondaryIndex(before,rename.indexName());
        if(before.indexes.stream().anyMatch(index->index.name.equalsIgnoreCase(rename.replacement())))
            throw new IllegalStateException("MYSQL_DDL_INDEX_REQUIRES_PLAN");
        TableSchema expected=Codec.decode(Codec.encode(before),TableSchema.class);
        expected.indexes.stream().filter(index->index.name.equals(rename.indexName())).findFirst().orElseThrow()
                .name=rename.replacement();
        // Compare the remaining definition by name because the source catalog sorts entries by index name.
        Map<String,TableSchema.Index> definitions=new TreeMap<>();
        for(var index:expected.indexes)definitions.put(index.name,index);
        if(live.indexes.size()!=definitions.size())
            throw new IllegalStateException("MYSQL_DDL_LAYOUT_REQUIRES_PLAN");
        expected.indexes=live.indexes.stream().map(index->definitions.get(index.name)).toList();
        TableSchema candidate=Codec.decode(Codec.encode(live),TableSchema.class);
        candidate.version=before.version;
        if(!Codec.encode(expected).equals(Codec.encode(candidate)))
            throw new IllegalStateException("MYSQL_DDL_LAYOUT_REQUIRES_PLAN");
        candidate.version=Math.addExact(before.version,1);
        candidate.validate();
        return candidate;
    }

    private static TableSchema approvedRemoval(IndexRemoval removal,TableSchema before,TableSchema live){
        removedIndex(before,removal);
        TableSchema expected=Codec.decode(Codec.encode(before),TableSchema.class);
        expected.indexes.removeIf(index->removal.indexName().equals(index.name));
        TableSchema candidate=Codec.decode(Codec.encode(live),TableSchema.class);
        candidate.version=before.version;
        if(!Codec.encode(expected).equals(Codec.encode(candidate)))
            throw new IllegalStateException("MYSQL_DDL_LAYOUT_REQUIRES_PLAN");
        candidate.version=Math.addExact(before.version,1);
        candidate.validate();
        return candidate;
    }

    public static Map<String, Object> review(PipelineConfig config, Path original, long failureGeneration) throws Exception {
        return operate(config, original, failureGeneration, null, null,()->{});
    }

    public static Map<String, Object> apply(PipelineConfig config, Path original, long failureGeneration,
                                             String approvedSha256, String requestId) throws Exception {
        validateApproval(approvedSha256,requestId);
        return operate(config, original, failureGeneration, approvedSha256, requestId,()->{});
    }

    public static Map<String,Object> reviewNative(PipelineConfig config,long failureGeneration)throws Exception{
        return operate(config,null,failureGeneration,null,null,()->{});
    }

    public static Map<String,Object> applyNative(PipelineConfig config,long failureGeneration,
                                                 String approvedSha256,String requestId,Runnable authorize)throws Exception{
        validateApproval(approvedSha256,requestId);
        return operate(config,null,failureGeneration,approvedSha256,requestId,authorize);
    }

    public static void validateApproval(String approvedSha256,String requestId){
        if(approvedSha256==null||!approvedSha256.matches("[a-f0-9]{64}")||requestId==null
                ||!requestId.matches("[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}"))
            throw new IllegalArgumentException("MYSQL_DDL_APPROVAL_INVALID");
    }

    public static boolean supported(PipelineConfig config){
        return "MYSQL".equals(config.effectiveSourceType())&&!config.targets.isEmpty()
                &&"EXTERNAL".equals(config.journal.mode)&&config.journal.product==TargetProduct.POSTGRESQL
                &&config.targets.stream().allMatch(target->target.product==TargetProduct.POSTGRESQL);
    }

    private static boolean colocated(PipelineConfig config){
        var account=config.targets.getFirst();
        return config.targets.stream().allMatch(target->Objects.equals(config.journal.url,target.url)
                &&Objects.equals(account.username,target.username)&&Objects.equals(account.password,target.password));
    }

    static void ddlSession(Connection c,boolean coordinator)throws Exception{
        c.setAutoCommit(false);
        try (var statement = c.createStatement()) {
            statement.execute("SET LOCAL search_path TO pg_catalog");
            statement.execute("SET LOCAL row_security TO off");
            statement.execute("SET LOCAL statement_timeout TO '30s'");
            statement.execute("SET LOCAL idle_in_transaction_session_timeout TO '"+(coordinator?120:30)+"s'");
            statement.execute("SET LOCAL lock_timeout TO '2s'");
        }
    }

    private static Connection targetConnection(PipelineConfig.Target target)throws Exception{
        return JdbcConnections.open("org.postgresql.Driver",target.url,target.username,target.password);
    }

    private static Map<String, Object> operate(PipelineConfig config, Path original, long failureGeneration,
                                                String approvedSha256, String requestId,Runnable authorize) throws Exception {
        if(!supported(config))throw new IllegalStateException("MYSQL_DDL_SHARED_POSTGRESQL_REQUIRED");
        var targets=config.targets.stream().sorted(Comparator.comparing(target -> target.id)).toList();
        boolean applying=approvedSha256!=null,shared=colocated(config);
        try (JdbcJournal journal = new JdbcJournal(config.existingJournalSettings())) {
            journal.verifyIdentity(config.fingerprint(), config.subscribers());
            try (Connection c=shared?targetConnection(targets.getFirst()):journal.connect()) {
                ddlSession(c,!shared);
                Map<String, Object> state = journal.locked(c);
                if (!config.fingerprint().equals(state.get("fingerprint")))
                    throw new IllegalStateException("JOURNAL_IDENTITY_MISMATCH");
                String generation = (String)state.get("generation");
                if (applying) {
                    Receipt previous = readReceipt(c, journal, requestId);
                    if(previous!=null)
                        return replay(c,previous,state,failureGeneration,approvedSha256,authorize);
                }
                if(!shared&&MIGRATION_PENDING.equals(state.get("errorCode")))
                    return recoverSplit(c,journal,config,targets,state,failureGeneration,approvedSha256,requestId,authorize);
                if (failureGeneration != (long)state.get("errorGeneration") || !"ERROR".equals(state.get("state"))
                        || !MysqlQueryEvidence.FAILURE_CODE.equals(state.get("errorCode")) || state.get("owner") != null)
                    throw new IllegalStateException("MYSQL_DDL_CAPTURE_CUT_CHANGED");
                long sequence = (long)state.get("next") - 1;
                requireDrained(c, journal, targets, sequence, state,"MYSQL_DDL");
                SourcePosition checkpoint = Codec.decode((String)state.get("captured"), SourcePosition.class);
                Map<String, Object> observation = journal.mysqlQueryEvidence(failureGeneration, checkpoint);
                if (!(observation.get("event") instanceof MysqlQueryEvidence evidence))
                    throw new IllegalStateException("MYSQL_DDL_ORIGINAL_QUERY_UNAVAILABLE");
                if (evidence.decodedSqlBytes()>MAX_SQL_BYTES)
                    throw new IllegalArgumentException("MYSQL_DDL_ORIGINAL_QUERY_LIMIT");
                var old = byId(journal.currentSchemas(c));
                SourcePosition afterPosition = evidence.positionAfter(checkpoint);
                Addition addition;
                TableSchema before;
                TableSchema after;
                try (var source = new MysqlCdcSource(config.legacy(), new TreeSet<>(config.databases), generation)) {
                    byte[] sql;
                    if(original==null)sql=source.reviewedMigrationQuery(checkpoint,evidence);
                    else try(var input=Files.newInputStream(original)){sql=input.readNBytes(MAX_SQL_BYTES+1);}
                    if(sql.length>MAX_SQL_BYTES)throw new IllegalArgumentException("MYSQL_DDL_ORIGINAL_QUERY_LIMIT");
                    addition=originalAddition(evidence,sql);
                    var tableId=TableSchema.identity(addition.database(),"",addition.table());
                    before=old.get(tableId);
                    if(before==null)throw new IllegalStateException("MYSQL_DDL_TABLE_NOT_CAPTURED");
                    var live = byId(source.reviewedMigrationCatalog(checkpoint, evidence));
                    if (!old.keySet().equals(live.keySet())) throw new IllegalStateException("MYSQL_DDL_CATALOG_CHANGED");
                    TableSchema changed=live.remove(tableId);
                    after=switch(addition){
                        case ColumnAddition column->approvedLayout(column,before,changed);
                        case IndexAddition index->approvedIndex(index,before,changed);
                        case IndexRemoval index->approvedRemoval(index,before,changed);
                        case IndexRename index->approvedRename(index,before,changed);
                    };
                    for (var entry : live.entrySet()) {
                        TableSchema prior = old.get(entry.getKey());
                        entry.getValue().version = prior.version;
                        if (!Codec.encode(prior).equals(Codec.encode(entry.getValue())))
                            throw new IllegalStateException("MYSQL_DDL_CATALOG_CHANGED");
                    }
                }
                Journal.SnapshotState snapshot = journal.snapshot(c, "source", before.id, true);
                if (snapshot == null || !"COMPLETE".equals(snapshot.state))
                    throw new IllegalStateException("MYSQL_DDL_SNAPSHOT_INCOMPLETE");
                var destinations = new TreeMap<String, Destination>();
                var sinks = new TreeMap<String,JdbcSink>();
                IndexChange index=switch(addition){
                    case IndexAddition addIndex->addIndex.index();
                    case IndexRemoval removal->removedIndex(before,removal);
                    case IndexRename rename->{
                        var originalIndex=reviewedSecondaryIndex(before,rename.indexName());
                        yield new IndexChange(originalIndex.name,List.copyOf(originalIndex.columns),
                                originalIndex.unique,false,rename.replacement());
                    }
                    case ColumnAddition ignored->null;
                };
                for (var target : targets) {
                    if (!target.mappings.containsKey(addition.database())) continue;
                    requireSnapshotAcknowledged(c, journal, target.id, snapshot,"MYSQL_DDL");
                    var settings=config.targetSettings(target,generation);
                    if(shared){
                        JdbcSink sink=JdbcSink.reviewedMysqlDdl(settings,c);
                        destinations.put(target.id,sink.lockReviewedMysqlDdl(c,before,after,index,snapshot,sequence,
                                applying,false,false));
                        sinks.put(target.id,sink);
                    }else try(Connection destination=targetConnection(target)){
                        ddlSession(destination,false);
                        JdbcSink sink=JdbcSink.reviewedMysqlDdl(settings,destination);
                        destinations.put(target.id,sink.lockReviewedMysqlDdl(destination,before,after,index,snapshot,
                                sequence,applying,true,false));
                        destination.rollback();
                    }
                }
                if(destinations.isEmpty())throw new IllegalStateException("MYSQL_DDL_TABLE_NOT_CAPTURED");
                ColumnAddition column=addition instanceof ColumnAddition addColumn?addColumn:null;
                Plan plan = new Plan(config.pipelineId, config.fingerprint(), generation, (long)state.get("epoch"),
                        failureGeneration, sequence, snapshot.snapshotId, Map.copyOf(destinations),
                        addition.database(), addition.table(), column==null?null:column.column(), evidence.transactionId(),
                        (String)observation.get("fingerprint"), Codec.sha256(Codec.encode(checkpoint)),
                        Codec.sha256(Codec.encode(afterPosition)), Codec.sha256(Codec.encode(before)),
                        Codec.sha256(Codec.encode(after)), after.version, column==null?null:column.declaration(), index);
                if (!applying) {
                    c.rollback();
                    return Map.of("state", "REVIEWED", "plan", plan, "sha256", plan.digest());
                }
                if (!approvedSha256.equals(plan.digest())) throw new IllegalStateException("MYSQL_DDL_APPROVED_PLAN_CHANGED");
                authorize.run();
                if(!shared){
                    PostgresUniqueRestoreEvidence.requireSafeDdlSession(c,"MYSQL_DDL");
                    writeIntent(c,journal,new Intent(requestId,plan,before,after,afterPosition));
                    JdbcJournal.execute(c,"UPDATE "+journal.table("job")+" SET error_code=? WHERE pipeline_id=?",
                            MIGRATION_PENDING,config.pipelineId);
                    authorize.run();
                    c.commit();
                    ddlSession(c,true);
                    return recoverSplit(c,journal,config,targets,journal.locked(c),failureGeneration,
                            approvedSha256,requestId,authorize);
                }
                PostgresUniqueRestoreEvidence.requireSafeDdlSession(c,"MYSQL_DDL");
                for (var sink : sinks.entrySet())
                    sink.getValue().applyReviewedMysqlDdl(c,before,after,index,destinations.get(sink.getKey()));
                Receipt receipt=complete(c,journal,plan,after,afterPosition,requestId);
                authorize.run();
                c.commit();
                return Map.of("state", "APPLIED", "receipt", receipt);
            }
        }
    }

    private static Map<String,Object> replay(Connection c,Receipt receipt,Map<String,Object> state,
                                              long generation,String approved,Runnable authorize)throws Exception{
        if(!approved.equals(receipt.approvedSha256())||!receipt.plan().generation().equals(state.get("generation"))
                ||!receipt.plan().fingerprint().equals(state.get("fingerprint"))
                ||generation!=receipt.plan().failureGeneration())
            throw new IllegalStateException("MYSQL_DDL_REQUEST_CONFLICT");
        authorize.run();
        c.rollback();
        return Map.of("state","REPLAYED","receipt",receipt);
    }

    private static Map<String,Object> recoverSplit(Connection c,JdbcJournal journal,PipelineConfig config,
                                                   List<PipelineConfig.Target> targets,
                                                   Map<String,Object> state,long generation,String digest,
                                                   String requestId,Runnable authorize)throws Exception{
        if(digest!=null){
            Receipt prior=readReceipt(c,journal,requestId);
            if(prior!=null)return replay(c,prior,state,generation,digest,authorize);
        }
        if(generation!=(long)state.get("errorGeneration")||!"ERROR".equals(state.get("state"))
                ||state.get("owner")!=null||!MIGRATION_PENDING.equals(state.get("errorCode")))
            throw new IllegalStateException("MYSQL_DDL_CAPTURE_CUT_CHANGED");
        Intent intent=readIntent(c,journal,generation);
        Plan plan=intent.plan();
        if(!plan.generation().equals(state.get("generation"))||!plan.fingerprint().equals(state.get("fingerprint"))
                ||plan.epoch()!=(long)state.get("epoch")||plan.deliveredSequence()!=(long)state.get("next")-1
                ||!plan.checkpointBeforeSha256().equals(Codec.sha256((String)state.get("captured"))))
            throw new IllegalStateException("MYSQL_DDL_CAPTURE_CUT_CHANGED");
        if(digest==null){
            c.rollback();
            return Map.of("state","REVIEWED","plan",plan,"sha256",plan.digest(),"commitInProgress",true);
        }
        if(!digest.equals(plan.digest()))throw new IllegalStateException("MYSQL_DDL_APPROVED_PLAN_CHANGED");
        requireDrained(c,journal,targets,plan.deliveredSequence(),state,"MYSQL_DDL");
        TableSchema stored=byId(journal.currentSchemas(c)).get(intent.before().id);
        if(stored==null||!plan.schemaBeforeSha256().equals(Codec.sha256(Codec.encode(stored))))
            throw new IllegalStateException("MYSQL_DDL_CAPTURE_CUT_CHANGED");
        Journal.SnapshotState snapshot=journal.snapshot(c,"source",intent.before().id,true);
        if(snapshot==null||!"COMPLETE".equals(snapshot.state)||!plan.snapshotId().equals(snapshot.snapshotId))
            throw new IllegalStateException("MYSQL_DDL_SNAPSHOT_INCOMPLETE");
        authorize.run();
        PostgresUniqueRestoreEvidence.requireSafeDdlSession(c,"MYSQL_DDL");
        for(var target:targets){
            Destination expected=plan.destinations().get(target.id);
            if(expected==null)continue;
            requireSnapshotAcknowledged(c,journal,target.id,snapshot,"MYSQL_DDL");
            applyDestination(config.targetSettings(target,plan.generation()),target,intent,snapshot,expected,authorize);
        }
        Receipt receipt=complete(c,journal,plan,intent.after(),intent.positionAfter(),requestId);
        if(!intent.requestId().equals(requestId))
            writeReceipt(c,journal,new Receipt(intent.requestId(),digest,plan,receipt.resumeGeneration()));
        JdbcJournal.execute(c,"DELETE FROM "+journal.table(INTENT)+" WHERE pipeline_id=? AND error_generation=?",
                plan.pipelineId(),generation);
        authorize.run();
        c.commit();
        return Map.of("state","APPLIED","receipt",receipt);
    }

    private static void applyDestination(JdbcSink.Settings settings,PipelineConfig.Target target,Intent intent,
                                         Journal.SnapshotState snapshot,Destination expected,Runnable authorize)throws Exception{
        Plan plan=intent.plan();
        try(Connection remote=targetConnection(target);RepairConnectionGuard deadline=new RepairConnectionGuard(remote,30000)){
            ddlSession(remote,false);
            JdbcSink sink=JdbcSink.reviewedMysqlDdl(settings,remote);
            boolean committed=sink.reviewedMysqlDdlApplied(remote,intent.before(),intent.after());
            Destination observed=sink.lockReviewedMysqlDdl(remote,intent.before(),intent.after(),plan.index(),snapshot,
                    plan.deliveredSequence(),true,true,committed);
            if(!Codec.encode(expected).equals(Codec.encode(observed)))
                throw new IllegalStateException("MYSQL_DDL_TARGET_CUT_CHANGED");
            if(committed){
                remote.rollback();
                return;
            }
            authorize.run();
            PostgresUniqueRestoreEvidence.requireSafeDdlSession(remote,"MYSQL_DDL");
            sink.applyReviewedMysqlDdl(remote,intent.before(),intent.after(),plan.index(),expected);
            deadline.verify();
            authorize.run();
            remote.commit();
        }catch(java.sql.SQLException unavailable){
            if(unavailable.getSQLState()!=null&&unavailable.getSQLState().startsWith("08"))
                throw new IllegalStateException("MYSQL_DDL_TARGET_UNAVAILABLE",unavailable);
            throw unavailable;
        }
    }

    private static Receipt complete(Connection c,JdbcJournal journal,Plan plan,TableSchema after,
                                    SourcePosition afterPosition,String requestId)throws Exception{
        JdbcJournal.execute(c,"INSERT INTO "+journal.table("schema")
                        +" (pipeline_id,table_id,schema_version,payload,payload_hash) VALUES (?,?,?,?,?)",
                plan.pipelineId(),after.id,after.version,Codec.encode(after),plan.schemaAfterSha256());
        long resumeGeneration=Math.addExact(plan.failureGeneration(),1);
        JdbcJournal.execute(c,"UPDATE "+journal.table("job")
                        +" SET captured=?,run_state='PAUSED',error_code=?,error_generation=? WHERE pipeline_id=?",
                Codec.encode(afterPosition),"MYSQL_DDL_MIGRATION_APPLIED",resumeGeneration,plan.pipelineId());
        Receipt receipt=new Receipt(requestId,plan.digest(),plan,resumeGeneration);
        writeReceipt(c,journal,receipt);
        return receipt;
    }

    private static void writeIntent(Connection c,JdbcJournal journal,Intent intent)throws Exception{
        journal.ddl(c,"CREATE TABLE IF NOT EXISTS "+journal.table(INTENT)
                +" (pipeline_id VARCHAR(128) NOT NULL,error_generation BIGINT NOT NULL,payload TEXT NOT NULL,"
                +"payload_hash VARCHAR(64) NOT NULL,PRIMARY KEY (pipeline_id,error_generation))");
        journal.requirePhysicalEvidenceTable(c,INTENT);
        String payload=Codec.encode(intent);
        JdbcJournal.execute(c,"INSERT INTO "+journal.table(INTENT)+" (pipeline_id,error_generation,payload,payload_hash) VALUES (?,?,?,?)",
                intent.plan().pipelineId(),intent.plan().failureGeneration(),payload,Codec.sha256(payload));
    }

    private static Intent readIntent(Connection c,JdbcJournal journal,long generation)throws Exception{
        journal.requirePhysicalEvidenceTable(c,INTENT);
        try(var query=c.prepareStatement("SELECT payload,payload_hash FROM "+journal.table(INTENT)
                +" WHERE pipeline_id=? AND error_generation=?")){
            query.setString(1,journal.settings.pipelineId);
            query.setLong(2,generation);
            try(var rows=query.executeQuery()){
                if(!rows.next())throw new IllegalStateException("MYSQL_DDL_INTENT_INVALID");
                String payload=rows.getString(1);
                if(!Codec.sha256(payload).equals(rows.getString(2)))
                    throw new IllegalStateException("MYSQL_DDL_INTENT_INVALID");
                Intent intent=Codec.decode(payload,Intent.class);
                Plan plan=intent.plan();
                if(!journal.settings.pipelineId.equals(plan.pipelineId())||plan.failureGeneration()!=generation
                        ||!plan.schemaBeforeSha256().equals(Codec.sha256(Codec.encode(intent.before())))
                        ||!plan.schemaAfterSha256().equals(Codec.sha256(Codec.encode(intent.after())))
                        ||!plan.checkpointAfterSha256().equals(Codec.sha256(Codec.encode(intent.positionAfter()))))
                    throw new IllegalStateException("MYSQL_DDL_INTENT_INVALID");
                validateApproval(plan.digest(),intent.requestId());
                return intent;
            }
        }
    }

    private static Map<String, TableSchema> byId(List<TableSchema> tables) {
        var result = new TreeMap<String, TableSchema>();
        for (TableSchema table : tables) {
            if (result.putIfAbsent(table.id, table) != null) throw new IllegalStateException("MYSQL_DDL_CATALOG_CHANGED");
        }
        return result;
    }

    static void requireDrained(Connection c, JdbcJournal journal, List<PipelineConfig.Target> targets,
                                       long sequence, Map<String,Object> state,String prefix)throws Exception {
        if (sequence != (long)state.get("normalized")) throw new IllegalStateException(prefix+"_DELIVERY_NOT_DRAINED");
        Object all = journal.deliveryProgress(c).get("subscriptions");
        if (!(all instanceof Map<?, ?> subscriptions) || subscriptions.size()!=targets.size())
            throw new IllegalStateException(prefix+"_DELIVERY_NOT_DRAINED");
        for (var target : targets) {
            Journal.Subscription subscription = journal.subscription(c, target.id, true);
            if (subscription.acknowledged != sequence || !"RUNNING".equals(subscription.state)
                    || !(subscriptions.get(target.id) instanceof Map<?, ?> progress)
                    || !Long.toString(sequence).equals(progress.get("safeCoveredSequence"))
                    || progress.get("firstSkippedSequence") != null || progress.get("firstSourceExclusionAfterSequence") != null)
                throw new IllegalStateException(prefix+"_DELIVERY_NOT_DRAINED");
        }
        if (JdbcJournal.hasTargetGaps((int)state.get("format"))) JdbcSkipJournal.requireNoPending(journal,c,null);
    }

    static void requireSnapshotAcknowledged(Connection c, JdbcJournal journal,String target,
                                                     Journal.SnapshotState snapshot,String prefix)throws Exception {
        try (var query = c.prepareStatement("SELECT snapshot_id FROM " + journal.table("snapshot_ack")
                + " WHERE pipeline_id=? AND snapshot_scope='source' AND table_id=? AND subscription_id=?")) {
            query.setString(1,journal.settings.pipelineId);query.setString(2,snapshot.tableId);query.setString(3,target);
            try (var rows=query.executeQuery()) {
                if (!rows.next() || !snapshot.snapshotId.equals(rows.getString(1)))
                    throw new IllegalStateException(prefix+"_SNAPSHOT_INCOMPLETE");
            }
        }
    }

    private static Receipt readReceipt(Connection c, JdbcJournal journal, String requestId) throws Exception {
        String table = journal.table(LEDGER);
        try (var check = c.prepareStatement("SELECT to_regclass(?) IS NOT NULL")) {
            check.setString(1,table);
            try(var result = check.executeQuery()) {
                if (!result.next() || !result.getBoolean(1)) return null;
            }
        }
        journal.requirePhysicalEvidenceTable(c,LEDGER);
        try (var query = c.prepareStatement("SELECT payload,payload_hash FROM "+table+" WHERE pipeline_id=? AND request_id=?")) {
            query.setString(1,journal.settings.pipelineId);query.setString(2,requestId);
            try (var result=query.executeQuery()) {
                if (!result.next()) return null;
                String payload=result.getString(1);
                if (!Codec.sha256(payload).equals(result.getString(2))) throw new IllegalStateException("MYSQL_DDL_RECEIPT_INVALID");
                Receipt receipt=Codec.decode(payload,Receipt.class);
                if (!Objects.equals(receipt.requestId(),requestId) || !Objects.equals(receipt.approvedSha256(),receipt.plan().digest())
                        || !journal.settings.pipelineId.equals(receipt.plan().pipelineId()))
                    throw new IllegalStateException("MYSQL_DDL_RECEIPT_INVALID");
                return receipt;
            }
        }
    }

    private static void writeReceipt(Connection c, JdbcJournal journal, Receipt receipt) throws Exception {
        String table=journal.table(LEDGER);
        journal.ddl(c,"CREATE TABLE IF NOT EXISTS "+table
                +" (pipeline_id VARCHAR(128) NOT NULL,request_id VARCHAR(36) NOT NULL,payload TEXT NOT NULL,"
                +"payload_hash VARCHAR(64) NOT NULL,PRIMARY KEY (pipeline_id,request_id))");
        journal.requirePhysicalEvidenceTable(c,LEDGER);
        String payload=Codec.encode(receipt);
        JdbcJournal.execute(c,"INSERT INTO "+table+" (pipeline_id,request_id,payload,payload_hash) VALUES (?,?,?,?)",
                journal.settings.pipelineId,receipt.requestId(),payload,Codec.sha256(payload));
    }
}
