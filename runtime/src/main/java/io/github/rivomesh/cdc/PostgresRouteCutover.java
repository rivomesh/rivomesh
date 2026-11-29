package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.Sql;
import io.github.rivomesh.TargetOwnership;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/** Moves one PostgreSQL table route atomically with its colocated journal identity. */
public final class PostgresRouteCutover {
    record Move(String targetId,TableSchema table,TableRouting.Destination before,TableRouting.Destination after,
                        TableRouting.HashShards beforeShards,TableRouting.HashShards afterShards,List<RelationMove> relations,
                        boolean reshape) {
        boolean hashRename(){return beforeShards!=null&&!before.table().equals(after.table());}
    }
    private record RelationMove(TableRouting.Destination before,TableRouting.Destination after,int identityIndex) {}
    record RelationEvidence(List<String> ids,PostgresHashShards.Layout layout) {}
    record RouteChange(Map<String, PipelineConfig.Target> before, Map<String, PipelineConfig.Target> after) {}
    private record DeclaredTable(String database, String name) {}
    private PostgresRouteCutover(){}

    public static final class CommitUncertain extends SQLException {
        CommitUncertain(Throwable cause) { super("ROUTE_CUTOVER_COMMIT_UNCERTAIN", cause); }
    }

    public static Map<String,Object> apply(PipelineConfig before,PipelineConfig after)throws Exception{
        return apply(before, after, () -> {});
    }

    public static boolean supportsManaged(PipelineConfig before,PipelineConfig after) {
        return managedBlocker(before, after) == null;
    }

    public static String managedBlocker(PipelineConfig before, PipelineConfig after) {
        if (java.util.stream.Stream.concat(before.targets.stream(), after.targets.stream())
                .flatMap(target -> target.tableRoutes.stream()).anyMatch(rule -> rule.shardBucket() != null)) {
            return "ROUTE_CUTOVER_SHARDED_PLAN_REQUIRED";
        }
        try {
            routeChange(before, after);
            return null;
        } catch (IllegalArgumentException unsupported) {
            return switch (Objects.toString(unsupported.getMessage(), "")) {
                case "ROUTE_CUTOVER_COLOCATED_POSTGRESQL_REQUIRED", "ROUTE_CUTOVER_CONFIG_SCOPE_CHANGED",
                     "ROUTE_CUTOVER_TABLE_SCOPE_CHANGED", "ROUTE_CUTOVER_ONE_TABLE_REQUIRED",
                     "ROUTE_CUTOVER_SHARDED_PLAN_REQUIRED" -> unsupported.getMessage();
                default -> "ROUTE_CUTOVER_PROFILE_UNSUPPORTED";
            };
        }
    }

    public static Map<String,Object> apply(PipelineConfig before,PipelineConfig after,Runnable authorize)throws Exception{
        return apply(before, after, authorize, () -> {});
    }

    public static Map<String,Object> apply(PipelineConfig before,PipelineConfig after,Runnable authorize,
                                           Runnable confirmOriginal)throws Exception{
        var change = routeChange(before, after);
        var previous = change.before();
        var next = change.after();
        var storage=before.existingJournalSettings();
        var candidateStorage=after.existingJournalSettings();
        if(!storage.url.equals(candidateStorage.url)
                ||!storage.namespace.equals(candidateStorage.namespace)
                ||!Objects.equals(storage.username,candidateStorage.username))
            throw new IllegalArgumentException("ROUTE_CUTOVER_COLOCATED_POSTGRESQL_REQUIRED");

        boolean commitAttempted=false;
        try(JdbcJournal journal=new JdbcJournal(storage);Connection connection=journal.connect();
            RepairConnectionGuard deadline=new RepairConnectionGuard(connection,30000)){
            connection.setAutoCommit(false);
            var state=journal.locked(connection);
            var fingerprint=(String)state.get("fingerprint");
            var oldFingerprint=before.fingerprint();
            var newFingerprint=after.fingerprint();
            boolean alreadyApplied=newFingerprint.equals(fingerprint);
            if(!alreadyApplied&&!oldFingerprint.equals(fingerprint))
                throw new IllegalStateException("JOURNAL_IDENTITY_MISMATCH");
            if(!alreadyApplied)confirmOriginal.run();
            if(state.get("owner")!=null&&(long)state.get("lease")>journal.now(connection))
                throw new IllegalStateException("ROUTE_CUTOVER_STOP_WORKER_REQUIRED");
            if(!(state.get("state").equals("RUNNING")||"OPERATOR_PAUSED".equals(state.get("errorCode"))))
                throw new IllegalStateException("ROUTE_CUTOVER_HEALTHY_TASK_REQUIRED");
            journal.verifyIdentity(connection,fingerprint,before.subscribers());
            long sequence=(long)state.get("next")-1;
            if((long)state.get("normalized")!=sequence)throw new IllegalStateException("ROUTE_CUTOVER_DRAIN_REQUIRED");
            for(String target:previous.keySet()){
                var subscribed=journal.subscription(connection,target,true);
                if(subscribed.acknowledged!=sequence||!"RUNNING".equals(subscribed.state))
                    throw new IllegalStateException("ROUTE_CUTOVER_DRAIN_REQUIRED");
            }
            Move move=plannedMove(journal.currentSchemas(connection), previous, next, true);
            var snapshot=journal.snapshot(connection,"source",move.table.id,true);
            if(snapshot==null||!"COMPLETE".equals(snapshot.state))
                throw new IllegalStateException("ROUTE_CUTOVER_DRAIN_REQUIRED");
            String generation=(String)state.get("generation");
            var parent=alreadyApplied?move.after:move.before;
            var activeShards=alreadyApplied?move.afterShards:move.beforeShards;
            long epoch=(long)state.get("epoch");
            var activeConfig=alreadyApplied?after:before;
            var activeTargets=alreadyApplied?next:previous;
            verifyTargetCuts(connection,activeConfig,activeTargets,move,snapshot,generation,sequence,epoch);
            lockPhysicalTable(connection,qualified(parent),move.reshape);
            if(activeShards!=null)
                for(var leaf:activeShards.partitions())lockPhysicalTable(connection,qualified(leaf),move.reshape);
            var original=verifiedRelations(connection,activeConfig,activeTargets.get(move.targetId),move.table,
                    parent,activeShards,generation);
            String renamedObjects=move.hashRename()?renameObjects(connection,original.ids):null;
            String renameProof=renamedObjects==null?null:renameProof(move,before.pipelineId,generation,oldFingerprint,
                    newFingerprint,snapshot.snapshotId,sequence,epoch,original.ids,renamedObjects);
            var nextTarget=next.get(move.targetId);
            PostgresHashReshape.Evidence reshaped=null;
            String parentObjects=null;
            PostgresHashReshape.Cut reshapeCut=null;
            if(move.reshape){
                parentObjects=renameObjects(connection,List.of(original.ids.getFirst()));
                reshapeCut=new PostgresHashReshape.Cut(before.pipelineId,move.targetId,move.table.id,generation,snapshot.snapshotId,
                        sequence,epoch,oldFingerprint,newFingerprint);
                if(alreadyApplied)reshaped=PostgresHashReshape.recover(connection,parent,reshapeCut,move.table,
                        renameReceiptTable(nextTarget),original.layout,parentObjects,move.beforeShards,move.afterShards);
            }
            if(alreadyApplied&&renameProof!=null)
                requireRenameReceipt(connection,nextTarget,before.pipelineId,move.table.id,renameProof);
            for(var relation:move.relations){
                var unused=alreadyApplied?relation.before:relation.after;
                if(PostgresHashShards.exists(connection,unused))
                    throw new IllegalStateException("ROUTE_CUTOVER_DESTINATION_EXISTS");
            }

            if(!alreadyApplied){
                authorize.run();
                if(move.reshape){
                    var shards=new PostgresHashShards(after.targetSettings(nextTarget,generation));
                    reshaped=PostgresHashReshape.reshape(connection,shards,parent,move.beforeShards,move.afterShards,reshapeCut,
                            move.table,renameReceiptTable(nextTarget),original.layout,parentObjects);
                    if(!parentObjects.equals(renameObjects(connection,List.of(reshaped.afterOids().getFirst()))))
                        throw new IllegalStateException("ROUTE_CUTOVER_RELATION_CHANGED");
                }else{
                    relocate(connection,before,after,move,nextTarget,original,generation,renamedObjects,renameProof);
                }
                for(var target:previous.values()){
                    String receipts=Sql.pg(target.metadataSchema)+"."+Sql.pg(PostgresTargetObjectMigration.name("job"));
                    exactUpdate(connection,"UPDATE "+receipts+" SET fingerprint=? WHERE pipeline_id=? AND subscription_id=? AND fingerprint=?",
                            newFingerprint,before.pipelineId,target.id,oldFingerprint);
                }
                exactUpdate(connection,"UPDATE "+journal.table("job")+" SET fingerprint=?,owner=NULL,lease_until=0"
                                +" WHERE pipeline_id=? AND fingerprint=?",newFingerprint,before.pipelineId,oldFingerprint);
                verifyTargetCuts(connection,after,next,move,snapshot,generation,sequence,epoch);
                authorize.run();
            }
            deadline.verify();
            commitAttempted=true;
            connection.commit();
            var report=result(move,original,alreadyApplied,sequence,generation);
            if(reshaped!=null)report.put("hashReshape",PostgresHashReshape.report(reshaped));
            return report;
        } catch(Exception failure) {
            if(commitAttempted)throw new CommitUncertain(failure);
            throw failure;
        }
    }

    private static void relocate(Connection connection,PipelineConfig before,PipelineConfig after,Move move,
                                 PipelineConfig.Target nextTarget,RelationEvidence original,String generation,
                                 String renamedObjects,String renameProof)throws Exception{
        for(var relation:move.relations){
            claimDestination(connection,relation.after,before.pipelineId,move.targetId,generation);
            moveTable(connection,relation);
        }
        if(!Objects.equals(move.beforeShards,move.afterShards)){
            var shards=new PostgresHashShards(after.targetSettings(nextTarget,generation));
            shards.relocateReceipt(connection,move.table.id,move.after,move.afterShards,original.layout);
        }
        var relocated=verifiedRelations(connection,after,nextTarget,move.table,move.after,move.afterShards,generation);
        if(!original.ids.equals(relocated.ids))throw new IllegalStateException("ROUTE_CUTOVER_RELATION_CHANGED");
        if(renameProof!=null){
            if(!renamedObjects.equals(renameObjects(connection,relocated.ids)))throw new IllegalStateException("ROUTE_CUTOVER_RELATION_CHANGED");
            saveRenameReceipt(connection,nextTarget,before.pipelineId,move.table.id,renameProof);
        }
        for(var relation:move.relations){
            String oldOwner=Sql.pg(relation.before.namespace())+"."+Sql.pg(TargetOwnership.CURRENT_TABLE);
            exactUpdate(connection,"DELETE FROM "+oldOwner+" WHERE table_name=? AND pipeline_id=? AND subscription_id=? AND generation=?",
                    relation.before.table(),before.pipelineId,move.targetId,generation);
        }
    }

    static String renameObjects(Connection connection,List<String> ids)throws SQLException{
        var objects=new ArrayList<String>();
        int validPrimaryIndexes=0;
        try(var query=connection.prepareStatement("""
                WITH monitored AS (SELECT pg_catalog.unnest(CAST(? AS pg_catalog.oid[])) AS id)
                SELECT pg_catalog.jsonb_build_array('index',pg_catalog.to_jsonb(i),c.relname,c.relnamespace,c.relam,c.relkind,c.reloptions,
                    (SELECT pg_catalog.array_agg(a.inhparent ORDER BY a.inhparent) FROM pg_catalog.pg_inherits a WHERE a.inhrelid=i.indexrelid))::text AS evidence,
                    i.indisprimary AND i.indisvalid AND i.indisready AND i.indislive AS valid_primary
                FROM pg_catalog.pg_index i JOIN monitored t ON t.id=i.indrelid
                    JOIN pg_catalog.pg_class c ON c.oid=i.indexrelid
                UNION ALL
                SELECT pg_catalog.jsonb_build_array('constraint',pg_catalog.to_jsonb(k))::text,false
                FROM pg_catalog.pg_constraint k JOIN monitored t ON t.id=k.conrelid
                UNION ALL
                SELECT DISTINCT pg_catalog.jsonb_build_array('view',v.oid,v.relname,v.relnamespace,r.oid,r.ev_enabled)::text,false
                FROM monitored t JOIN pg_catalog.pg_depend d ON d.refobjid=t.id
                    JOIN pg_catalog.pg_rewrite r ON r.oid=d.objid JOIN pg_catalog.pg_class v ON v.oid=r.ev_class
                WHERE d.refclassid='pg_catalog.pg_class'::regclass AND d.classid='pg_catalog.pg_rewrite'::regclass
                    AND v.relkind IN ('v','m')
                ORDER BY evidence
                """)){
            query.setString(1,"{"+String.join(",",ids)+"}");
            try(var rows=query.executeQuery()){
                while(rows.next()){
                    objects.add(rows.getString(1));
                    if(rows.getBoolean(2))validPrimaryIndexes++;
                }
            }
        }
        if(validPrimaryIndexes!=ids.size())throw new IllegalStateException("ROUTE_CUTOVER_RELATION_CHANGED");
        return Codec.sha256(Codec.encode(objects));
    }

    private static String renameProof(Move move,String pipeline,String generation,String oldFingerprint,String newFingerprint,
                                      String snapshot,long sequence,long epoch,List<String> ids,String renamedObjects){
        return Codec.sha256(Codec.encode(List.of(pipeline,move.targetId,move.table.id,generation,oldFingerprint,newFingerprint,
                snapshot,sequence,epoch,ids,renamedObjects)));
    }

    static String renameReceiptTable(PipelineConfig.Target target){
        return Sql.pg(target.metadataSchema)+"."+Sql.pg(PostgresTargetObjectMigration.name("shard_layout"));
    }

    private static void saveRenameReceipt(Connection connection,PipelineConfig.Target target,String pipeline,String table,String proof)throws SQLException{
        String receipts=renameReceiptTable(target);
        try(var sql=connection.createStatement()){
            sql.execute("ALTER TABLE "+receipts+" ADD COLUMN IF NOT EXISTS route_rename_proof VARCHAR(64)");
        }
        exactUpdate(connection,"UPDATE "+receipts+" SET route_rename_proof=? WHERE pipeline_id=? AND subscription_id=? AND table_id=?",
                proof,pipeline,target.id,table);
    }

    private static void requireRenameReceipt(Connection connection,PipelineConfig.Target target,String pipeline,String table,String proof)throws SQLException{
        try(var query=connection.prepareStatement("SELECT pg_catalog.to_jsonb(r)->>'route_rename_proof' FROM "+renameReceiptTable(target)
                +" r WHERE pipeline_id=? AND subscription_id=? AND table_id=? FOR UPDATE")){
            query.setString(1,pipeline);
            query.setString(2,target.id);
            query.setString(3,table);
            try(var rows=query.executeQuery()){
                if(!rows.next()||!proof.equals(rows.getString(1)))throw new IllegalStateException("ROUTE_CUTOVER_RELATION_CHANGED");
            }
        }
    }

    private static void claimDestination(Connection connection,TableRouting.Destination destination,
                                         String pipeline,String target,String generation)throws SQLException{
        try(var sql=connection.createStatement()){
            sql.execute("CREATE SCHEMA IF NOT EXISTS "+Sql.pg(destination.namespace()));
        }
        TargetOwnership.requirePostgresLayout(connection,destination.namespace());
        TargetOwnership.initialize(connection,destination.namespace(),false,TargetOwnership.CURRENT_TABLE);
        TargetOwnership.claim(connection,destination.namespace(),destination.table(),pipeline,target,generation,TargetOwnership.CURRENT_TABLE);
    }

    private static Map<String,Object> result(Move move,RelationEvidence original,boolean alreadyApplied,long sequence,String generation){
        var report=new LinkedHashMap<String,Object>(Map.of(
                "code",alreadyApplied?"ROUTE_CUTOVER_ALREADY_APPLIED":"ROUTE_CUTOVER_APPLIED",
                "targetId",move.targetId,"sourceTable",move.table.qualifiedName(),
                "sequence",Long.toString(sequence),"generation",generation));
        var relations=move.relations.stream().map(relation -> Map.of("from",qualified(relation.before),
                "to",qualified(relation.after),"relationOid",original.ids.get(relation.identityIndex))).toList();
        if(relations.size()==1)report.putAll(relations.getFirst());
        else if(!relations.isEmpty())report.put("relations",relations);
        return report;
    }

    static Map<String,PipelineConfig.Target> colocatedTargets(PipelineConfig config){
        if(!"EXTERNAL".equals(config.journal.mode)||config.journal.product!=TargetProduct.POSTGRESQL
                ||config.journal.writerAssignment!=null||config.journal.managedWriter
                ||config.journal.splitStoreHandoff||config.journal.replicateLocalJournal)
            throw new IllegalArgumentException("ROUTE_CUTOVER_PROFILE_UNSUPPORTED");
        Map<String,PipelineConfig.Target> targets=new TreeMap<>();
        for(var target:config.targets){
            if(target.product!=TargetProduct.POSTGRESQL
                    ||target.effectiveSyncMode()!=PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL
                    ||target.postgresExistingForeignKeys||target.tableRoutes.stream().anyMatch(rule -> rule.shardBucket() != null))
                throw new IllegalArgumentException("ROUTE_CUTOVER_PROFILE_UNSUPPORTED");
            if(!Objects.equals(config.journal.url,target.url)||!Objects.equals(config.journal.username,target.username))
                throw new IllegalArgumentException("ROUTE_CUTOVER_COLOCATED_POSTGRESQL_REQUIRED");
            targets.put(target.id,target);
        }
        return targets;
    }

    static RouteChange routeChange(PipelineConfig before, PipelineConfig after) {
        var previous = colocatedTargets(before);
        var next = colocatedTargets(after);
        if (!before.fingerprintWithoutTableRoutes().equals(after.fingerprintWithoutTableRoutes())
                || before.fingerprint().equals(after.fingerprint()))
            throw new IllegalArgumentException("ROUTE_CUTOVER_CONFIG_SCOPE_CHANGED");

        var declared = new HashSet<DeclaredTable>();
        for (var target : previous.values()) {
            var candidate = next.get(target.id);
            if (target.explicitTablesOnly != candidate.explicitTablesOnly)
                throw new IllegalArgumentException("ROUTE_CUTOVER_TABLE_SCOPE_CHANGED");
            for (var rule : target.tableRoutes) declared.add(new DeclaredTable(rule.sourceDatabase(), rule.sourceTable()));
            for (var rule : candidate.tableRoutes) declared.add(new DeclaredTable(rule.sourceDatabase(), rule.sourceTable()));
        }
        var tables = new ArrayList<TableSchema>();
        for (var declaration : declared) {
            var table = new TableSchema();
            table.database = declaration.database();
            table.name = declaration.name();
            tables.add(table);
        }
        // Establish one physical route change before staging or connecting. Apply repeats the check against the locked journal catalog.
        var proposal=plannedMove(tables,previous,next,false);
        if(proposal.reshape){
            if(!"MYSQL".equals(before.effectiveSourceType())||java.util.stream.Stream.concat(
                    proposal.beforeShards.partitions().stream(),proposal.afterShards.partitions().stream())
                    .anyMatch(leaf->leaf.namespace().equalsIgnoreCase(before.journal.namespace)))
                throw new IllegalArgumentException("ROUTE_CUTOVER_SHARDED_PLAN_REQUIRED");
        }
        return new RouteChange(previous, next);
    }

    static Move plannedMove(Collection<TableSchema> tables, Map<String,PipelineConfig.Target> before,
                                    Map<String,PipelineConfig.Target> after,boolean discovered){
        var changed=new ArrayList<Move>();
        for(String target:before.keySet()){
            var original=before.get(target).routing();
            var candidate=after.get(target).routing();
            if(discovered){
                original.verify(tables);
                candidate.verify(tables);
            }else{
                original.verifyNames(tables);
                candidate.verifyNames(tables);
            }
            for(var table:tables){
                var previous=original.resolve(table);
                var next=candidate.resolve(table);
                var oldShards=original.shards(table);
                var newShards=candidate.shards(table);
                if(Objects.equals(previous,next)&&Objects.equals(oldShards,newShards))continue;
                if(previous==null||next==null)throw new IllegalArgumentException("ROUTE_CUTOVER_TABLE_SCOPE_CHANGED");
                boolean reshape=PostgresHashReshape.supports(previous,next,oldShards,newShards,before.get(target),after.get(target),before.size());
                var relations=reshape?List.<RelationMove>of():Objects.equals(oldShards,newShards)?List.of(new RelationMove(previous,next,0))
                        :hashMoves(previous,next,oldShards,newShards);
                changed.add(new Move(target,table,previous,next,oldShards,newShards,relations,reshape));
            }
        }
        if(changed.size()!=1)throw new IllegalArgumentException("ROUTE_CUTOVER_ONE_TABLE_REQUIRED");
        return changed.getFirst();
    }

    private static List<RelationMove> hashMoves(TableRouting.Destination parentBefore,TableRouting.Destination parentAfter,
                                                 TableRouting.HashShards before,TableRouting.HashShards after){
        if(!parentBefore.namespace().equals(parentAfter.namespace())||before==null||after==null||!before.key().equals(after.key())
                ||before.partitions().size()!=after.partitions().size())
            throw new IllegalArgumentException("ROUTE_CUTOVER_SHARDED_PLAN_REQUIRED");
        var moves=new ArrayList<RelationMove>();
        boolean rename=!parentBefore.table().equals(parentAfter.table());
        if(rename)moves.add(new RelationMove(parentBefore,parentAfter,0));
        for(int remainder=0;remainder<before.partitions().size();remainder++){
            var previous=before.partitions().get(remainder);
            var next=after.partitions().get(remainder);
            if(!rename&&previous.equals(next))continue;
            String suffix="_p"+remainder;
            boolean stable=rename?previous.namespace().equals(next.namespace())
                    &&previous.table().equals(parentBefore.table()+suffix)&&next.table().equals(parentAfter.table()+suffix)
                    :previous.table().equals(next.table());
            if(!stable)
                throw new IllegalArgumentException("ROUTE_CUTOVER_SHARDED_PLAN_REQUIRED");
            moves.add(new RelationMove(previous,next,remainder+1));
        }
        if(moves.isEmpty())throw new IllegalArgumentException("ROUTE_CUTOVER_SHARDED_PLAN_REQUIRED");
        return List.copyOf(moves);
    }

    static RelationEvidence verifiedRelations(Connection connection,PipelineConfig config,PipelineConfig.Target target,
                                                       TableSchema table,TableRouting.Destination parent,
                                                       TableRouting.HashShards shards,String generation)throws SQLException{
        List<String> relations;
        PostgresHashShards.Layout layout=null;
        if(shards==null){
            relations=List.of(RepairDependencies.verifyPostgresRelation(connection,parent.namespace(),parent.table()));
        }else{
            layout=new PostgresHashShards(config.targetSettings(target,generation)).verifiedLayout(connection,table.id,parent,shards);
            relations=layout.relationIds();
            for(var leaf:shards.partitions())
                TargetOwnership.lockAndVerify(connection,leaf.namespace(),leaf.table(),config.pipelineId,target.id,
                        generation,TargetOwnership.CURRENT_TABLE);
        }
        TargetOwnership.lockAndVerify(connection,parent.namespace(),parent.table(),config.pipelineId,target.id,
                generation,TargetOwnership.CURRENT_TABLE);
        for(String relation:relations)RepairDependencies.postgresTruncateForeignKeys(connection,relation,java.util.Set.of());
        return new RelationEvidence(relations,layout);
    }

    static void verifyTargetCuts(Connection connection,PipelineConfig config,Map<String,PipelineConfig.Target> targets,
                                         Move move,Journal.SnapshotState snapshot,String generation,long sequence,long epoch)throws Exception{
        for(var target:targets.values()){
            boolean moving=target.id.equals(move.targetId);
            try(JdbcSink sink=JdbcSink.reviewedMysqlDdl(config.targetSettings(target,generation),connection)){
                sink.requireRouteCut(connection,moving?move.table:null,moving?snapshot:null,sequence,epoch);
            }
        }
    }

    private static void moveTable(Connection connection,RelationMove move)throws SQLException{
        // Rename first so PostgreSQL can move across schemas containing another table with the old name.
        try(var sql=connection.createStatement()){
            String name=move.before.table();
            if(!name.equals(move.after.table())){
                sql.execute("ALTER TABLE "+qualified(move.before)+" RENAME TO "+Sql.pg(move.after.table()));
                name=move.after.table();
            }
            if(!move.before.namespace().equals(move.after.namespace()))
                sql.execute("ALTER TABLE "+Sql.pg(move.before.namespace())+"."+Sql.pg(name)
                        +" SET SCHEMA "+Sql.pg(move.after.namespace()));
        }
    }

    private static String qualified(TableRouting.Destination destination){
        return Sql.pg(destination.namespace())+"."+Sql.pg(destination.table());
    }

    static void lockPhysicalTable(Connection connection,String relation,boolean reshape)throws SQLException{
        try(var sql=connection.createStatement()){
            sql.execute("LOCK TABLE ONLY "+relation+" IN ACCESS EXCLUSIVE MODE"+(reshape?" NOWAIT":""));
        }catch(SQLException failure){
            if(reshape&&"55P03".equals(failure.getSQLState()))
                throw new IllegalStateException("ROUTE_CUTOVER_RESHAPE_RELATION_BUSY");
            throw failure;
        }
    }

    private static void exactUpdate(Connection connection,String sql,Object... values)throws SQLException{
        if(JdbcJournal.execute(connection,sql,values)!=1)
            throw new IllegalStateException("ROUTE_CUTOVER_RECEIPT_CHANGED");
    }
}
