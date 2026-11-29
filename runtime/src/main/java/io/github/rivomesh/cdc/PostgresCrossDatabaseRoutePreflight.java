package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.MysqlCdcSource;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.Sql;
import io.github.rivomesh.TargetOwnership;
import io.github.rivomesh.api.SourcePosition;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/** Checks a separately prepared PostgreSQL copy against a stopped original route. */
public final class PostgresCrossDatabaseRoutePreflight {
    private static final int MAX_ROWS = 10_000, MAX_ROW_BYTES = 256 * 1024;
    private static final long MAX_SCAN_BYTES = 16L * 1024 * 1024;
    private static final long REVIEW_MILLIS = 20_000;

    private PostgresCrossDatabaseRoutePreflight() {}

    public record Relation(String databaseSha256, String schema, String table, String oid, String fileNode,
                           String catalogSha256) {}
    public record Cut(String generation, long journalEpoch, long targetEpoch, long sequence,
                      String sourcePositionSha256, String snapshotId, String sourceReceiptSha256,
                      String targetReceiptSha256, boolean retainedProjectionVerified) {}
    public record Review(String state, String pipelineId, String subscriptionId, String sourceTable,
                         Relation original, Relation candidate, Cut cut, long verifiedRows, String rowsSha256,
                         String planSha256) {}
    public record ManagementReview(Review review, boolean managedWriteProfile) {}

    record Route(PipelineConfig.Target original, PipelineConfig.Target candidate,
                         TableRouting.Rule from, TableRouting.Rule to) {}
    record Database(String system, String oid) {
        String fingerprint() { return hash(List.of(system, oid)); }
    }
    private record Rows(long count, String sha256) {}
    record CapturedCut(Cut cut, TableSchema schema) {}
    private record SourceReceipt(String hash, boolean projectionVerified) {}

    public static Review review(PipelineConfig original, PipelineConfig candidate) throws Exception {
        return review(original, candidate, () -> {});
    }

    /** Retains the default review limit and also honours the caller's monotonic deadline. */
    public static Review review(PipelineConfig original, PipelineConfig candidate, long ownerDeadlineNanos) throws Exception {
        return reviewForManagement(original, candidate, ownerDeadlineNanos).review();
    }

    public static ManagementReview reviewForManagement(PipelineConfig original, PipelineConfig candidate, long deadline) throws Exception {
        return review(original, candidate, deadline, () -> {});
    }

    static Review review(PipelineConfig original, PipelineConfig candidate, Runnable betweenSnapshots) throws Exception {
        return review(original, candidate, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(REVIEW_MILLIS), betweenSnapshots).review();
    }

    private static ManagementReview review(PipelineConfig original, PipelineConfig candidate, long ownerDeadlineNanos,
                                 Runnable betweenSnapshots) throws Exception {
        original.validate();
        candidate.validate();
        var route = route(original, candidate);
        long now = System.nanoTime();
        long deadline = now + Math.min(TimeUnit.MILLISECONDS.toNanos(REVIEW_MILLIS), ownerDeadlineNanos - now);
        var observed = observe(original, candidate, route, deadline);
        betweenSnapshots.run();
        try {
            if (!observed.equals(observe(original, candidate, route, deadline))) throw fail("CROSS_DATABASE_ROUTE_REVIEW_STALE");
        } catch (IllegalStateException changed) {
            if ("CROSS_DATABASE_ROUTE_REVIEW_TIMEOUT".equals(changed.getMessage())) throw changed;
            throw fail("CROSS_DATABASE_ROUTE_REVIEW_STALE");
        }
        remaining(deadline);
        return observed;
    }

    static Route route(PipelineConfig before, PipelineConfig after) {
        if (!"MYSQL".equals(before.effectiveSourceType()) || before.targets.size()!=1 || after.targets.size()!=1
                || !"EXTERNAL".equals(before.journal.mode) || before.journal.product!=TargetProduct.POSTGRESQL
                || before.journal.writerAssignment!=null || before.journal.managedWriter || before.journal.splitStoreHandoff
                || before.journal.replicateLocalJournal || before.journal.automaticFailover) {
            throw fail("CROSS_DATABASE_ROUTE_PROFILE_UNSUPPORTED");
        }
        var original = before.targets.getFirst();
        var candidate = after.targets.getFirst();
        requireOrdinaryTarget(original);
        requireOrdinaryTarget(candidate);
        if (!Objects.equals(before.journal.url, original.url) || !Objects.equals(before.journal.username, original.username))
            throw fail("CROSS_DATABASE_ROUTE_ORIGINAL_JOURNAL_NOT_COLOCATED");
        var from = original.tableRoutes.getFirst();
        var to = candidate.tableRoutes.getFirst();
        if (!Objects.equals(from.sourceDatabase(), to.sourceDatabase()) || !Objects.equals(from.sourceTable(), to.sourceTable())
                || !unchangedSettings(before).equals(unchangedSettings(after))) throw fail("CROSS_DATABASE_ROUTE_CONFIG_SCOPE_CHANGED");
        return new Route(original, candidate, from, to);
    }

    private static void requireOrdinaryTarget(PipelineConfig.Target target) {
        if (target.product!=TargetProduct.POSTGRESQL || target.effectiveSyncMode()!=PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL
                || target.postgresExistingForeignKeys || !target.explicitTablesOnly || target.tableRoutes.size()!=1
                || target.tableRoutes.getFirst().sharded()) throw fail("CROSS_DATABASE_ROUTE_PROFILE_UNSUPPORTED");
    }

    private static ObjectNode unchangedSettings(PipelineConfig config) {
        ObjectNode document = Codec.JSON.valueToTree(config);
        ((ObjectNode)document.path("targets").get(0)).remove(List.of("url","username","password","metadataSchema","tableRoutes"));
        return document;
    }

    private static ManagementReview observe(PipelineConfig before, PipelineConfig after, Route route, long deadline) throws Exception {
        try (var original = connect(route.original,deadline); var target = connect(route.candidate,deadline);
             var sourceGuard = new RepairConnectionGuard(original,remaining(deadline));
             var targetGuard = new RepairConnectionGuard(target,remaining(deadline))) {
            pin(original,route.from);
            pin(target,route.to);
            var sourceId = physicalDatabase(original, true);
            var targetId = physicalDatabase(target, true);
            if (sourceId.equals(targetId)) throw fail("CROSS_DATABASE_ROUTE_SAME_DATABASE");
            try (var journal = JdbcJournal.openForPostgresReview(before.existingJournalSettings(),original)) {
                var captured = cut(before,route,journal,original);
                TableSchema table = captured.schema;
                try (var shape = JdbcSink.reviewedMysqlDdl(after.targetSettings(route.candidate,captured.cut.generation),target)) {
                    shape.validateShape(target,table);
                }
                var originalRelation = relation(original,sourceId,route.from);
                var targetRelation = relation(target,targetId,route.to);
                if (!originalRelation.catalogSha256.equals(targetRelation.catalogSha256))
                    throw fail("CROSS_DATABASE_ROUTE_TARGET_CATALOG_MISMATCH");
                requireUnclaimed(target,route);
                var originalRows = rows(original,route.from,table,sourceGuard);
                var targetRows = rows(target,route.to,table,targetGuard);
                if (!originalRows.equals(targetRows)) throw fail("CROSS_DATABASE_ROUTE_ROWS_MISMATCH");
                sourceGuard.verify();
                targetGuard.verify();
                String plan = hash(List.of(before.fingerprint(),after.fingerprint(),originalRelation,targetRelation,captured.cut,originalRows));
                var review = new Review("COPY_VERIFIED",before.pipelineId,route.original.id,table.qualifiedName(),originalRelation,
                        targetRelation,captured.cut,originalRows.count,originalRows.sha256,plan);
                return new ManagementReview(review, managedWriterSettings(original) && managedWriterSettings(target));
            }
        } catch (SQLException error) {
            remaining(deadline);
            String state = error.getSQLState();
            if ("42P01".equals(state)||"3F000".equals(state)) throw fail("CROSS_DATABASE_ROUTE_RELATION_MISSING");
            if ("55P03".equals(state)||"57014".equals(state)) throw fail("CROSS_DATABASE_ROUTE_READ_BUSY");
            if ("42501".equals(state)) throw fail("CROSS_DATABASE_ROUTE_READ_DENIED");
            throw fail("CROSS_DATABASE_ROUTE_READ_UNAVAILABLE");
        } catch (IllegalStateException error) {
            if ("REPAIR_TIMED_OUT".equals(error.getMessage())) throw fail("CROSS_DATABASE_ROUTE_REVIEW_TIMEOUT");
            throw error;
        }
    }

    private static boolean managedWriterSettings(Connection connection) throws SQLException {
        try (var statement=connection.createStatement();var row=statement.executeQuery("""
                SELECT current_user=session_user AND current_setting('fsync')='on'
                       AND current_setting('full_page_writes')='on' AND current_setting('wal_level')<>'minimal'
                       AND current_setting('max_prepared_transactions')::integer >= 2
                """)) {
            return row.next() && row.getBoolean(1);
        }
    }

    static Connection connect(PipelineConfig.Target target,long deadline)throws SQLException {
        long loginMillis = Math.min(3_000, remaining(deadline));
        String url=target.url+(target.url.contains("?")?"&":"?")
                +"loginTimeout="+(loginMillis/1000.0)+"&connectTimeout=3&socketTimeout=5&cancelSignalTimeout=1";
        var properties = new Properties();
        if (target.username != null) properties.setProperty("user", target.username);
        if (target.password != null) properties.setProperty("password", target.password);
        // Connect without extra session queries before the per-connection deadline guard is installed.
        var connection = new org.postgresql.Driver().connect(url, properties);
        if (connection == null) throw new SQLException("DRIVER_URL_MISMATCH", "08001");
        return connection;
    }

    private static void pin(Connection connection,TableRouting.Rule rule)throws SQLException {
        pin(connection, rule, true);
    }

    static void pin(Connection connection, TableRouting.Rule rule, boolean readOnly) throws SQLException {
        connection.setAutoCommit(false);
        try(var sql=connection.createStatement()){
            sql.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ " + (readOnly ? "READ ONLY" : "READ WRITE"));
            sql.execute("SET LOCAL search_path TO pg_catalog");
            sql.execute("SET LOCAL row_security TO off");
            sql.execute("SET LOCAL TIME ZONE 'UTC'");
            sql.execute("SET LOCAL statement_timeout='5s'");
            sql.execute("SET LOCAL lock_timeout='2s'");
            sql.execute("LOCK TABLE ONLY "+qualified(rule) + (readOnly ? " IN ACCESS SHARE" : " IN SHARE") + " MODE NOWAIT");
        }
    }

    static Database physicalDatabase(Connection connection, boolean pinnedReadOnly)throws SQLException {
        try(var sql=connection.createStatement();var rows=sql.executeQuery("""
                SELECT system_identifier::text,(SELECT oid::text FROM pg_database WHERE datname=current_database()),
                    current_setting('server_version_num')::int,current_setting('server_encoding'),pg_is_in_recovery(),
                    current_setting('transaction_read_only'),current_setting('transaction_isolation') FROM pg_control_system()
                """)){
            if(!rows.next()||rows.getString(1)==null||rows.getString(2)==null||rows.getInt(3)/10_000!=17
                    ||!"UTF8".equals(rows.getString(4))||rows.getBoolean(5)
                    ||pinnedReadOnly&&(!"on".equals(rows.getString(6))||!"repeatable read".equals(rows.getString(7))))
                throw fail("CROSS_DATABASE_ROUTE_POSTGRES_PROFILE_UNSUPPORTED");
            return new Database(rows.getString(1),rows.getString(2));
        }
    }

    static CapturedCut cut(PipelineConfig config,Route route,JdbcJournal journal,Connection c)throws Exception {
        journal.verifyIdentity(c,config.fingerprint(),config.subscribers());
        var job=journal.readJob(c);
        if(job.get("owner")!=null&&(long)job.get("lease")>journal.now(c)) throw fail("CROSS_DATABASE_ROUTE_STOP_WORKER_REQUIRED");
        boolean healthy="RUNNING".equals(job.get("state"))&&job.get("errorCode")==null;
        boolean stopped="PAUSED".equals(job.get("state"))&&"OPERATOR_PAUSED".equals(job.get("errorCode"));
        if(!healthy&&!stopped) throw fail("CROSS_DATABASE_ROUTE_HEALTHY_CUT_REQUIRED");
        long sequence=(long)job.get("next")-1,epoch=(long)job.get("epoch");
        var sub=journal.subscription(c,route.original.id,false);
        if(sequence<0||epoch<1||!"RUNNING".equals(sub.state)||sub.errorCode!=null
                ||(long)job.get("normalized")!=sequence||sub.acknowledged!=sequence)
            throw fail("CROSS_DATABASE_ROUTE_DRAIN_REQUIRED");
        if(JdbcJournal.hasTargetGaps((int)job.get("format"))){
            JdbcSkipJournal.requireNoPending(journal,c,route.original.id);
            if(Boolean.TRUE.equals(JdbcSkipJournal.summary(journal,c).get("hasGaps")))
                throw fail("CROSS_DATABASE_ROUTE_GAPS_REQUIRE_PLAN");
        }
        var schemas=journal.currentSchemas(c);
        if(schemas.size()!=1) throw fail("CROSS_DATABASE_ROUTE_TABLE_SCOPE_UNSUPPORTED");
        var table=schemas.getFirst();
        if(!route.from.sourceDatabase().equals(table.database)||!route.from.sourceTable().equals(table.name)
                ||table.primaryKey.isEmpty()||table.columns.size()>128||table.primaryKey.size()>8
                ||table.primaryKey.stream().anyMatch(key->!Set.of(TableSchema.Type.INT64,TableSchema.Type.UINT64,
                    TableSchema.Type.DECIMAL,TableSchema.Type.STRING).contains(table.columns.get(table.column(key)).type)))
            throw fail("CROSS_DATABASE_ROUTE_TABLE_SCOPE_UNSUPPORTED");
        var snapshot=journal.snapshot(c,"source",table.id,false);
        if(snapshot==null||!"COMPLETE".equals(snapshot.state)||snapshot.snapshotId==null)
            throw fail("CROSS_DATABASE_ROUTE_SNAPSHOT_UNVERIFIED");
        try(var query=c.prepareStatement("SELECT snapshot_id FROM "+journal.table("snapshot_ack")
                +" WHERE pipeline_id=? AND subscription_id=? AND snapshot_scope='source' AND table_id=?")){
            query.setString(1,config.pipelineId);query.setString(2,route.original.id);query.setString(3,table.id);
            try(var rows=query.executeQuery()){
                if(!rows.next()||!snapshot.snapshotId.equals(rows.getString(1))) throw fail("CROSS_DATABASE_ROUTE_SNAPSHOT_UNVERIFIED");
            }
        }
        String sourcePosition=(String)job.get("captured"),generation=(String)job.get("generation");
        if(sourcePosition==null||generation==null) throw fail("CROSS_DATABASE_ROUTE_CUT_UNVERIFIED");
        var captured=Codec.decode(sourcePosition,SourcePosition.class);
        if(!config.source.clusterId.equals(captured.getSourceId())||!MysqlCdcSource.coversRetainedPosition(captured,snapshot.baseline))
            throw fail("CROSS_DATABASE_ROUTE_CUT_UNVERIFIED");
        try(var sink=JdbcSink.reviewedMysqlDdl(config.targetSettings(route.original,generation),c)){
            sink.requireTargetAdditionCut(c,List.of(table),Map.of(table.id,snapshot),sequence,epoch,false);
        }
        String receipts=Sql.pg(route.original.metadataSchema)+"."+Sql.pg(PostgresTargetObjectMigration.name("job"));
        try(var query=c.prepareStatement("SELECT epoch,transaction_id,transaction_hash FROM "+receipts
                +" WHERE pipeline_id=? AND subscription_id=? AND generation=? AND stream_seq=?")){
            query.setString(1,config.pipelineId);query.setString(2,route.original.id);query.setString(3,generation);query.setLong(4,sequence);
            try(var rows=query.executeQuery()){
                if(!rows.next())throw fail("CROSS_DATABASE_ROUTE_CUT_UNVERIFIED");
                String targetHash=rows.getString(3);
                var sourceReceipt=sourceReceipt(journal,c,sequence,rows.getString(2),targetHash,table);
                return new CapturedCut(new Cut(generation,epoch,rows.getLong(1),sequence,Codec.sha256(sourcePosition),
                        snapshot.snapshotId,sourceReceipt.hash,targetHash,sourceReceipt.projectionVerified),table);
            }
        }
    }

    private static SourceReceipt sourceReceipt(JdbcJournal journal,Connection c,long sequence,String transaction,
                                               String targetHash,TableSchema table)throws SQLException {
        if(sequence==0)return new SourceReceipt(null,false);
        try(var query=c.prepareStatement("SELECT r.payload_hash,n.raw_hash,n.payload_hash,"
                +" CASE WHEN octet_length(n.payload)<=2097152 THEN n.payload END FROM "+journal.table("receipt")
                +" r LEFT JOIN "+journal.table("normalized")+" n ON n.pipeline_id=r.pipeline_id AND n.stream_seq=r.stream_seq"
                +" WHERE r.pipeline_id=? AND r.stream_seq=? AND r.transaction_id=?")){
            query.setString(1,journal.settings.pipelineId);query.setLong(2,sequence);query.setString(3,transaction);
            try(var rows=query.executeQuery()){
                if(!rows.next()||!io.github.rivomesh.recovery.FailureEvidence.hash(rows.getString(1)))
                    throw fail("CROSS_DATABASE_ROUTE_CUT_UNVERIFIED");
                String raw=rows.getString(1),normalizedRaw=rows.getString(2),payloadHash=rows.getString(3),payload=rows.getString(4);
                // A fully acknowledged transaction can have been collected. Its immutable source receipt and native sink receipt remain.
                if(normalizedRaw==null)return new SourceReceipt(raw,false);
                if(payload==null)throw fail("CROSS_DATABASE_ROUTE_RECEIPT_LIMIT");
                if(!raw.equals(normalizedRaw)||!Codec.sha256(payload).equals(payloadHash))
                    throw fail("CROSS_DATABASE_ROUTE_CUT_UNVERIFIED");
                var normalized=Codec.decode(payload,SourceTransaction.class);
                if(!transaction.equals(normalized.id))throw fail("CROSS_DATABASE_ROUTE_CUT_UNVERIFIED");
                var projected=TransactionProjection.project(normalized,change->table.id.equals(change.tableId)?table:null,ignored->true);
                if(!Codec.sha256(Codec.encode(projected)).equals(targetHash))throw fail("CROSS_DATABASE_ROUTE_CUT_UNVERIFIED");
                return new SourceReceipt(raw,true);
            }
        }
    }

    static Relation relation(Connection c,Database database,TableRouting.Rule rule)throws SQLException {
        String oid=RepairDependencies.verifyPostgresRelation(c,rule.targetNamespace(),rule.targetTable());
        RepairDependencies.postgresTruncateForeignKeys(c,oid,Set.of());
        try(var query=c.prepareStatement("SELECT pg_relation_filenode(oid)::text FROM pg_class WHERE oid=?::oid AND relpersistence='p'")){
            query.setString(1,oid);
            try(var rows=query.executeQuery()){
                if(!rows.next()||rows.getString(1)==null)throw fail("CROSS_DATABASE_ROUTE_RELATION_UNSUPPORTED");
                return new Relation(database.fingerprint(),rule.targetNamespace(),rule.targetTable(),oid,
                        rows.getString(1),catalog(c,oid));
            }
        }
    }

    private static String catalog(Connection c,String oid)throws SQLException {
        var entries=new ArrayList<String>();
        try(var query=c.prepareStatement("""
                WITH relation AS (SELECT ?::oid AS id)
                SELECT jsonb_build_array('column',a.attnum,a.attname,format_type(a.atttypid,a.atttypmod),a.attnotnull,
                    a.attidentity,a.attgenerated,n.nspname,co.collname,co.collprovider,co.collisdeterministic,
                    pg_get_expr(d.adbin,d.adrelid))::text AS entry
                FROM relation r JOIN pg_attribute a ON a.attrelid=r.id
                    LEFT JOIN pg_attrdef d ON d.adrelid=r.id AND d.adnum=a.attnum
                    LEFT JOIN pg_collation co ON co.oid=a.attcollation LEFT JOIN pg_namespace n ON n.oid=co.collnamespace
                WHERE a.attnum>0 AND NOT a.attisdropped
                UNION ALL SELECT jsonb_build_array('constraint',k.contype,k.convalidated,pg_get_constraintdef(k.oid))::text
                FROM relation r JOIN pg_constraint k ON k.conrelid=r.id
                UNION ALL SELECT jsonb_build_array('index',am.amname,i.indisunique,i.indisprimary,i.indisvalid,i.indisready,i.indislive,
                    i.indnkeyatts,i.indnatts,i.indnullsnotdistinct,pg_get_expr(i.indpred,i.indrelid),
                    ARRAY(SELECT pg_get_indexdef(i.indexrelid,k,false) FROM generate_series(1,i.indnatts::int) k ORDER BY k))::text
                FROM relation r JOIN pg_index i ON i.indrelid=r.id JOIN pg_class idx ON idx.oid=i.indexrelid
                    JOIN pg_am am ON am.oid=idx.relam ORDER BY entry LIMIT 513
                """)){
            query.setString(1,oid);
            try(var rows=query.executeQuery()){
                while(rows.next()){
                    if(entries.size()==512)throw fail("CROSS_DATABASE_ROUTE_CATALOG_LIMIT");
                    entries.add(rows.getString(1));
                }
            }
        }
        return hash(entries);
    }

    static void requireUnclaimed(Connection c,Route route)throws SQLException {
        TargetOwnership.requirePostgresLayout(c,route.to.targetNamespace());
        PostgresTargetObjectMigration.requireCurrentLayout(c,route.candidate.metadataSchema);
        String owner=Sql.pg(route.to.targetNamespace())+"."+Sql.pg(TargetOwnership.CURRENT_TABLE);
        String targetMeta=Sql.pg(route.candidate.metadataSchema)+"."+Sql.pg(PostgresTargetObjectMigration.name("job"));
        try(var query=c.prepareStatement("SELECT to_regclass(?),to_regclass(?)")){
            query.setString(1,owner);query.setString(2,targetMeta);
            try(var rows=query.executeQuery()){
                rows.next();
                if(rows.getString(1)!=null||rows.getString(2)!=null) throw fail("CROSS_DATABASE_ROUTE_CANDIDATE_NOT_ISOLATED");
            }
        }
    }

    static void verifyRows(Connection connection, TableRouting.Rule rule, TableSchema table, Review expected,
                           RepairConnectionGuard guard) throws Exception {
        var observed = rows(connection, rule, table, guard);
        if (observed.count != expected.verifiedRows || !observed.sha256.equals(expected.rowsSha256))
            throw fail("CROSS_DATABASE_ROUTE_PLAN_ROWS_CHANGED");
    }

    private static Rows rows(Connection c,TableRouting.Rule rule,TableSchema table,RepairConnectionGuard guard)throws Exception {
        String columns=table.columns.stream().map(col->Sql.pg(col.name)).collect(Collectors.joining(","));
        String order=table.primaryKey.stream().map(key->Sql.pg(key)
                +(table.columns.get(table.column(key)).type==TableSchema.Type.STRING?" COLLATE pg_catalog.\"C\"":""))
                .collect(Collectors.joining(","));
        var digest=MessageDigest.getInstance("SHA-256");
        long bytes=0,count=0;
        try(var query=c.prepareStatement("SELECT "+columns+" FROM "+qualified(rule)+" ORDER BY "+order+" LIMIT "+(MAX_ROWS+1))){
            query.setFetchSize(64);
            try(var rows=query.executeQuery()){
                while(rows.next()){
                    if(++count>MAX_ROWS)throw fail("CROSS_DATABASE_ROUTE_SCAN_LIMIT");
                    guard.verify();
                    var row=JdbcTargetRead.readRow(rows,table,TargetProduct.POSTGRESQL,MAX_ROW_BYTES,guard::verify);
                    byte[] canonical=RowValues.canonical(table,row.values).getBytes(StandardCharsets.UTF_8);
                    if(canonical.length>MAX_ROW_BYTES||(bytes+=canonical.length)>MAX_SCAN_BYTES)throw fail("CROSS_DATABASE_ROUTE_SCAN_LIMIT");
                    digest.update(canonical);
                    digest.update((byte)'\n');
                }
            }
        }
        return new Rows(count,HexFormat.of().formatHex(digest.digest()));
    }

    private static String qualified(TableRouting.Rule rule){return Sql.pg(rule.targetNamespace())+"."+Sql.pg(rule.targetTable());}
    private static String hash(Object value){return Codec.sha256(Codec.encode(value));}
    private static IllegalStateException fail(String code){return new IllegalStateException(code);}
    private static long remaining(long deadline){
        long millis=TimeUnit.NANOSECONDS.toMillis(deadline-System.nanoTime());
        if(millis<1)throw fail("CROSS_DATABASE_ROUTE_REVIEW_TIMEOUT");
        return millis;
    }
}
