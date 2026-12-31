package io.github.rivomesh.cdc;

import io.github.rivomesh.LegacyJdbcOperations;

import io.github.rivomesh.api.DatabaseSourceProvider.LegacyTaskFeature;
import io.github.rivomesh.api.JournalStoreProvider.Maintenance;

import io.github.rivomesh.api.JdbcTargetProvider.RecoveryCapability;

import io.github.rivomesh.api.JdbcReceiptFingerprints.Scope;
import io.github.rivomesh.api.JdbcHashPartitions;
import io.github.rivomesh.api.JdbcHashReshape;
import io.github.rivomesh.api.JdbcRouteMaintenance;
import io.github.rivomesh.api.JdbcTargetDialect;

import io.github.rivomesh.PipelineConfig;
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
import java.util.Set;
import java.util.TreeMap;

/** Moves one JDBC table route atomically with its colocated journal identity. */
public final class RouteCutover {
    record Move(String targetId,TableSchema table,TableRouting.Destination before,TableRouting.Destination after,
                        TableRouting.HashShards beforeShards,TableRouting.HashShards afterShards,List<RelationMove> relations,
                        boolean reshape) {
        boolean hashRename(){return beforeShards!=null&&!before.table().equals(after.table());}
    }
    static JdbcRouteMaintenance nativeRoutes(PipelineConfig.Target target) {
        return JdbcTargets.requireMaintenance(target.productId()).routes();
    }

    private static JdbcHashReshape nativeReshape(PipelineConfig.Target target) {
        return JdbcTargets.requireMaintenance(target.productId()).hashPartitions().reshape();
    }

    private record RelationMove(TableRouting.Destination before,TableRouting.Destination after,int identityIndex) {}
    record RelationEvidence(List<String> ids,JdbcHashPartitions.Layout layout) {}
    record RouteChange(Map<String, PipelineConfig.Target> before, Map<String, PipelineConfig.Target> after) {}
    private record DeclaredTable(String database, String name) {}
    private RouteCutover(){}

    public static final class CommitUncertain extends SQLException {
        CommitUncertain(Throwable cause) { super("ROUTE_CUTOVER_COMMIT_UNCERTAIN", cause); }
    }

    public static Map<String,Object> apply(PipelineConfig before,PipelineConfig after)throws Exception{
        return apply(before, after, () -> {});
    }

    public static boolean supportsManaged(PipelineConfig before,PipelineConfig after) {
        return managedBlocker(before, after) == null;
    }

    private static final String JOURNAL_REQUIRED =
            LegacyJdbcOperations.name("routeCutoverJournalRequired", "ROUTE_CUTOVER_COLOCATED_JDBC_REQUIRED");

    public static String managedBlocker(PipelineConfig before, PipelineConfig after) {
        if (java.util.stream.Stream.concat(before.targets.stream(), after.targets.stream())
                .flatMap(target -> target.tableRoutes.stream()).anyMatch(rule -> rule.shardBucket() != null)) {
            return "ROUTE_CUTOVER_SHARDED_PLAN_REQUIRED";
        }
        try {
            routeChange(before, after);
            return null;
        } catch (IllegalArgumentException unsupported) {
            if (JOURNAL_REQUIRED.equals(unsupported.getMessage())) return JOURNAL_REQUIRED;
            return switch (Objects.toString(unsupported.getMessage(), "")) {
                case "ROUTE_CUTOVER_CONFIG_SCOPE_CHANGED",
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
            throw new IllegalArgumentException(JOURNAL_REQUIRED);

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
            long sequence=requireDrained(journal,connection,state,fingerprint,before.subscribers());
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
            var activeTarget=activeTargets.get(move.targetId);
            var routes=nativeRoutes(activeTarget);
            verifyTargetCuts(connection,activeConfig,activeTargets,move,snapshot,generation,sequence,epoch);
            routes.lock(connection,JdbcHashShards.relation(parent),move.reshape);
            if(activeShards!=null)
                for(var leaf:activeShards.partitions())routes.lock(connection,JdbcHashShards.relation(leaf),move.reshape);
            var original=verifiedRelations(connection,activeConfig,activeTarget,move.table,
                    parent,activeShards,generation);
            String renamedObjects=move.hashRename()?routes.objectFingerprint(connection,original.ids):null;
            String renameProof=renamedObjects==null?null:renameProof(move,before.pipelineId,generation,oldFingerprint,
                    newFingerprint,snapshot.snapshotId,sequence,epoch,original.ids,renamedObjects);
            var nextTarget=next.get(move.targetId);
            JdbcHashReshape.Evidence reshaped=null;
            String parentObjects=null;
            JdbcHashReshape.Cut reshapeCut=null;
            if(move.reshape){
                parentObjects=routes.objectFingerprint(connection,List.of(original.ids.getFirst()));
                reshapeCut=new JdbcHashReshape.Cut(before.pipelineId,move.targetId,move.table.id,generation,snapshot.snapshotId,
                        sequence,epoch,oldFingerprint,newFingerprint);
                if(alreadyApplied) {
                    var receipts=JdbcHashShards.receiptScope(before.pipelineId,nextTarget);
                    reshaped=nativeReshape(activeTarget).recover(connection,receipts,
                            JdbcHashShards.relation(parent),reshapeCut,move.table,original.layout,parentObjects,
                            JdbcHashShards.layout(move.beforeShards),JdbcHashShards.layout(move.afterShards),
                            JdbcHashShards.ownership(JdbcTargets.dialect(activeTarget)));
                }
            }
            if(alreadyApplied&&renameProof!=null)
                routes.requireRenameReceipt(connection,JdbcHashShards.receiptScope(before.pipelineId,nextTarget),move.table.id,renameProof);
            for(var relation:move.relations){
                var unused=alreadyApplied?relation.before:relation.after;
                if(routes.exists(connection,JdbcHashShards.relation(unused)))
                    throw new IllegalStateException("ROUTE_CUTOVER_DESTINATION_EXISTS");
            }

            if(!alreadyApplied){
                authorize.run();
                if(move.reshape){
                    var receipts=JdbcHashShards.receiptScope(before.pipelineId,nextTarget);
                    reshaped=nativeReshape(activeTarget).reshape(connection,receipts,
                            JdbcHashShards.relation(parent),JdbcHashShards.layout(move.beforeShards),
                            JdbcHashShards.layout(move.afterShards),reshapeCut,move.table,original.layout,
                            parentObjects,JdbcHashShards.ownership(JdbcTargets.dialect(activeTarget)));
                    if(!parentObjects.equals(routes.objectFingerprint(connection,List.of(reshaped.afterOids().getFirst()))))
                        throw new IllegalStateException("ROUTE_CUTOVER_RELATION_CHANGED");
                }else{
                    relocate(connection,before,after,move,nextTarget,original,generation,renamedObjects,renameProof);
                }
                for(var target:previous.values()){
                    if (TargetReceiptFingerprints.replace(connection, target, new Scope(before.pipelineId, target.id),
                            oldFingerprint, newFingerprint) != 1)
                        throw new IllegalStateException("ROUTE_CUTOVER_RECEIPT_CHANGED");
                }
                exactUpdate(connection,"UPDATE "+journal.table("job")+" SET fingerprint=?,owner=NULL,lease_until=0"
                                +" WHERE pipeline_id=? AND fingerprint=?",newFingerprint,before.pipelineId,oldFingerprint);
                verifyTargetCuts(connection,after,next,move,snapshot,generation,sequence,epoch);
                authorize.run();
            }
            var report=result(routes,move,original,alreadyApplied,sequence,generation);
            if(reshaped!=null)report.put("hashReshape",reshapeReport(reshaped));
            deadline.verify();
            commitAttempted=true;
            connection.commit();
            return report;
        } catch(Exception failure) {
            if(commitAttempted)throw new CommitUncertain(failure);
            throw failure;
        }
    }

    static long requireDrained(JdbcJournal journal,Connection connection,Map<String,Object> state,
                               String fingerprint,List<String> targets) throws Exception {
        if(state.get("owner")!=null&&(long)state.get("lease")>journal.now(connection))
            throw new IllegalStateException("ROUTE_CUTOVER_STOP_WORKER_REQUIRED");
        if(!(state.get("state").equals("RUNNING")||"OPERATOR_PAUSED".equals(state.get("errorCode"))))
            throw new IllegalStateException("ROUTE_CUTOVER_HEALTHY_TASK_REQUIRED");
        journal.verifyIdentity(connection,fingerprint,targets);
        long sequence=(long)state.get("next")-1;
        if((long)state.get("normalized")!=sequence)throw new IllegalStateException("ROUTE_CUTOVER_DRAIN_REQUIRED");
        for(String target:targets){
            var subscribed=journal.subscription(connection,target,true);
            if(subscribed.acknowledged!=sequence||!"RUNNING".equals(subscribed.state))
                throw new IllegalStateException("ROUTE_CUTOVER_DRAIN_REQUIRED");
        }
        return sequence;
    }

    private static void relocate(Connection connection,PipelineConfig before,PipelineConfig after,Move move,
                                 PipelineConfig.Target nextTarget,RelationEvidence original,String generation,
                                 String renamedObjects,String renameProof)throws Exception{
        var routes=nativeRoutes(nextTarget);
        var dialect=JdbcTargets.dialect(nextTarget);
        for(var relation:move.relations){
            claimDestination(connection,routes,dialect,relation.after,before.pipelineId,move.targetId,generation);
            routes.move(connection,JdbcHashShards.relation(relation.before),JdbcHashShards.relation(relation.after));
        }
        if(!Objects.equals(move.beforeShards,move.afterShards)){
            var shards=new JdbcHashShards(after.targetSettings(nextTarget,generation));
            shards.relocateReceipt(connection,move.table.id,move.after,move.afterShards,original.layout);
        }
        var relocated=verifiedRelations(connection,after,nextTarget,move.table,move.after,move.afterShards,generation);
        if(!original.ids.equals(relocated.ids))throw new IllegalStateException("ROUTE_CUTOVER_RELATION_CHANGED");
        if(renameProof!=null){
            if(!renamedObjects.equals(routes.objectFingerprint(connection,relocated.ids)))throw new IllegalStateException("ROUTE_CUTOVER_RELATION_CHANGED");
            routes.saveRenameReceipt(connection,JdbcHashShards.receiptScope(before.pipelineId,nextTarget),move.table.id,renameProof);
        }
        for(var relation:move.relations){
            if (TargetOwnership.release(connection, relation.before.namespace(), relation.before.table(), before.pipelineId,
                    move.targetId, generation, dialect.ownershipTable()) != 1)
                throw new IllegalStateException("ROUTE_CUTOVER_RECEIPT_CHANGED");
        }
    }

    private static String renameProof(Move move,String pipeline,String generation,String oldFingerprint,String newFingerprint,
                                      String snapshot,long sequence,long epoch,List<String> ids,String renamedObjects){
        return Codec.sha256(Codec.encode(List.of(pipeline,move.targetId,move.table.id,generation,oldFingerprint,newFingerprint,
                snapshot,sequence,epoch,ids,renamedObjects)));
    }

    private static void claimDestination(Connection connection, JdbcRouteMaintenance routes, JdbcTargetDialect dialect,
                                         TableRouting.Destination destination, String pipeline, String target, String generation)
            throws SQLException {
        routes.ensureNamespace(connection,destination.namespace());
        dialect.ensureOwnership(connection,destination.namespace());
        TargetOwnership.claim(connection,destination.namespace(),destination.table(),pipeline,target,generation,dialect.ownershipTable());
    }

    private static Map<String,Object> result(JdbcRouteMaintenance routes, Move move, RelationEvidence original,
                                             boolean alreadyApplied, long sequence, String generation) {
        var report=new LinkedHashMap<String,Object>(Map.of(
                "code",alreadyApplied?"ROUTE_CUTOVER_ALREADY_APPLIED":"ROUTE_CUTOVER_APPLIED",
                "targetId",move.targetId,"sourceTable",move.table.qualifiedName(),
                "sequence",Long.toString(sequence),"generation",generation));
        var relations=move.relations.stream().map(relation -> Map.of("from",routes.relationName(JdbcHashShards.relation(relation.before)),
                "to",routes.relationName(JdbcHashShards.relation(relation.after)),"relationOid",original.ids.get(relation.identityIndex))).toList();
        if(relations.size()==1)report.putAll(relations.getFirst());
        else if(!relations.isEmpty())report.put("relations",relations);
        return report;
    }

    static Map<String,PipelineConfig.Target> colocatedTargets(PipelineConfig config){
        if(!"EXTERNAL".equals(config.journal.mode)||config.journal.writerAssignment!=null||config.journal.managedWriter
                ||config.journal.splitStoreHandoff||config.journal.replicateLocalJournal)
            throw new IllegalArgumentException("ROUTE_CUTOVER_PROFILE_UNSUPPORTED");
        Map<String,PipelineConfig.Target> targets=new TreeMap<>();
        for(var target:config.targets){
            if(!JournalStores.supportsTargetMaintenance(config.journal, target.productId(), Maintenance.COLOCATED)
                    || !JdbcTargets.supportsRecovery(target.productId(), RecoveryCapability.ROUTE_CUTOVER)
                    ||target.effectiveSyncMode()!=PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL
                    ||target.existingForeignKeys||target.tableRoutes.stream().anyMatch(rule -> rule.shardBucket() != null))
                throw new IllegalArgumentException("ROUTE_CUTOVER_PROFILE_UNSUPPORTED");
            if(!Objects.equals(config.journal.url,target.url)||!Objects.equals(config.journal.username,target.username))
                throw new IllegalArgumentException(JOURNAL_REQUIRED);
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
            if(!before.supportsLegacyTask(LegacyTaskFeature.COORDINATED_ROUTE_CHANGE)||java.util.stream.Stream.concat(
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
                boolean reshape=supportsReshape(previous,next,oldShards,newShards,before.get(target),after.get(target),before.size());
                var relations=reshape?List.<RelationMove>of():Objects.equals(oldShards,newShards)?List.of(new RelationMove(previous,next,0))
                        :hashMoves(previous,next,oldShards,newShards);
                changed.add(new Move(target,table,previous,next,oldShards,newShards,relations,reshape));
            }
        }
        if(changed.size()!=1)throw new IllegalArgumentException("ROUTE_CUTOVER_ONE_TABLE_REQUIRED");
        return changed.getFirst();
    }

    private static boolean supportsReshape(TableRouting.Destination before, TableRouting.Destination after,
                                          TableRouting.HashShards from, TableRouting.HashShards to,
                                          PipelineConfig.Target original, PipelineConfig.Target candidate, int targets) {
        return targets==1 && original.explicitTablesOnly && candidate.explicitTablesOnly
                && original.tableRoutes.size()==1 && candidate.tableRoutes.size()==1
                && before.equals(after) && from!=null && to!=null
                && nativeReshape(candidate).supports(JdbcHashShards.relation(before),
                        JdbcHashShards.layout(from),JdbcHashShards.layout(to));
    }

    private static Map<String,Object> reshapeReport(JdbcHashReshape.Evidence evidence) {
        int previous=evidence.beforeOids().size()-1,current=evidence.afterOids().size()-1;
        return Map.of("previousLeaves",previous,"currentLeaves",current,"parentOid",evidence.afterOids().getFirst(),
                "previousLeafOids",evidence.beforeOids().subList(1,previous+1),"currentLeafOids",evidence.afterOids().subList(1,current+1),
                "verifiedRows",evidence.rows().count());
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
        var maintenance=JdbcTargets.requireMaintenance(target.productId());
        String ownership=JdbcTargets.dialect(target).ownershipTable();
        List<String> relations;
        JdbcHashPartitions.Layout layout=null;
        if(shards==null){
            relations=List.of(maintenance.verifyPlainRelation(connection,JdbcHashShards.relation(parent)));
        }else{
            layout=new JdbcHashShards(config.targetSettings(target,generation)).verifiedLayout(connection,table.id,parent,shards);
            relations=layout.relationIds();
            for(var leaf:shards.partitions())
                TargetOwnership.lockAndVerify(connection,leaf.namespace(),leaf.table(),config.pipelineId,target.id,
                        generation,ownership);
        }
        TargetOwnership.lockAndVerify(connection,parent.namespace(),parent.table(),config.pipelineId,target.id,
                generation,ownership);
        for(String relation:relations)maintenance.verifyForeignKeyScope(connection,relation,Set.of());
        return new RelationEvidence(relations,layout);
    }

    static void verifyTargetCuts(Connection connection,PipelineConfig config,Map<String,PipelineConfig.Target> targets,
                                         Move move,Journal.SnapshotState snapshot,String generation,long sequence,long epoch)throws Exception{
        for(var target:targets.values()){
            boolean moving=target.id.equals(move.targetId);
            try(JdbcSink sink=JdbcSink.openSchemaReview(config.targetSettings(target,generation),connection)){
                sink.requireRouteCut(connection,moving?move.table:null,moving?snapshot:null,sequence,epoch);
            }
        }
    }

    private static void exactUpdate(Connection connection,String sql,Object... values)throws SQLException{
        if(JdbcJournal.execute(connection,sql,values)!=1)
            throw new IllegalStateException("ROUTE_CUTOVER_RECEIPT_CHANGED");
    }
}
