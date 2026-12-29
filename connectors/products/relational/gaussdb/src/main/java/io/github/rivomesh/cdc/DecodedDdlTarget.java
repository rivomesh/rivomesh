package io.github.rivomesh.cdc;

import io.github.rivomesh.GaussDbDdlBatch;
import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.SourceSchemaMigrationProvider.Participant;
import io.github.rivomesh.api.SourceSchemaMigrationProvider.TargetCatalog;
import io.github.rivomesh.api.JdbcTargetMaintenance.RelationLock;
import io.github.rivomesh.api.JdbcTargetSchemaChanges;
import io.github.rivomesh.api.JdbcTargetSchemaChanges.Alteration;
import io.github.rivomesh.api.JdbcTargetSchemaChanges.LifecycleChange;
import io.github.rivomesh.api.JdbcTargetSchemaChanges.WitnessScope;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/** GaussDB's verification and physical replay of an approved destination transition. */
final class DecodedDdlTarget {
    private final TargetCatalog sink;
    private final Participant participant;

    DecodedDdlTarget(Participant participant) {
        this.participant = participant;
        this.sink = participant.catalog();
    }

    record Cut(String relation, String identity, JsonNode index,
                               @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                               GaussDbDdlBatch.Rows constantRows,
                               @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                               String defaultBeforeHash,
                               @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                               String varcharBeforeHash,
                               @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                               String dropBeforeHash,
                               @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                               String actionBeforeHash,
                               @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                               JsonNode indexAction) {}

    Cut review(Connection c, TableSchema before, TableSchema after,
                                      Journal.SnapshotState original, long sequence, boolean applying,
                                      boolean completed, GaussDbDdlBatch.Change change,
                                      GaussDbDdlBatch.Rows sourceRows, Cut approved) throws Exception {
        var indexAction = GaussDbDdlBatch.targetIndex(change);
        if (indexAction != null) {
            var indexed = participant.review(before,after,indexAction,original,sequence,applying,completed);
            if (change.pairedIndex()) return reviewPair(c,before,change,indexed,completed,approved);
            return new Cut(indexed.path("relation").asText(),indexed.path("nativeCutSha256").asText(),null,null,
                    null,null,null,null,indexed);
        }
        if (sink.segmentedRoute(before) || !sink.includes(before)
                || before.primaryKey.size() != 1)
            throw new IllegalStateException("GAUSSDB_DDL_TARGET_SCOPE_INVALID");
        SinkAdapter.Checkpoint target = sink.locked(c,null);
        if (target.sequence != sequence || target.skipOperation != null)
            throw new IllegalStateException("GAUSSDB_DDL_TARGET_CUT_CHANGED");
        TableSchema current = completed ? after : before;
        var lifecycle = GaussDbDdlBatch.targetLifecycle(change);
        boolean dropping = lifecycle != null && lifecycle.alteration() == Alteration.TABLE_DROP;
        boolean dropped = completed && dropping;
        if (dropping && sink.explicitRoute(before))
            throw new IllegalStateException("GAUSSDB_DDL_TARGET_SCOPE_INVALID");
        if (dropped) sink.verifySchemaOwnership(c,current,true);
        else sink.lockMaintenanceTable(c,current,applying ? RelationLock.ACCESS_EXCLUSIVE : RelationLock.ACCESS_SHARE);
        SinkAdapter.SnapshotCheckpoint snapshot = sink.snapshotCheckpoint(c,current);
        if (!"COMPLETE".equals(snapshot.state) || !original.snapshotId.equals(snapshot.snapshotId)
                || original.rows != snapshot.rows || original.nextPart != snapshot.nextPart)
            throw new IllegalStateException("GAUSSDB_DDL_SNAPSHOT_INCOMPLETE");
        if (!dropped) sink.validateShape(c,current);
        if (change.binaryConstraint()!=null)
            sink.nativeSchemaChanges().verifyBinaryCheck(c,sink.maintenanceRelation(current),change.binaryConstraint(),
                    change.column(),completed,"GAUSSDB_DDL_TARGET_CUT_CHANGED");
        JsonNode projection = null;
        GaussDbDdlBatch.Rows constantRows = null;
        String defaultBeforeHash = null;
        String varcharBeforeHash = null;
        String dropBeforeHash = null;
        String actionBeforeHash = null;
        if (change.action()!=null || change.nullableAddition() && sourceRows==null) {
            if (lifecycle != null && lifecycle.alteration() == Alteration.TABLE_RENAME)
                verifyLifecycleTableRename(c,before,after,completed);
            String evidence;
            if (lifecycle == null) {
                if (completed) verifyGaussDdlColumn(c,current,change);
                if (change.filteredIndex()!=null)
                    sink.nativeSchemaChanges().verifyZeroFilteredIndex(c,sink.maintenanceRelation(current),
                            change.filteredIndex(),completed,"GAUSSDB_DDL_TARGET_CUT_CHANGED");
                evidence = Codec.sha256(Codec.encode(current.columns));
            } else evidence = lifecycleEvidence(c,current,lifecycle,completed,
                    "GAUSSDB_DDL_TARGET_CUT_CHANGED","GAUSSDB_DDL_DROP_COLUMN_DEPENDENCY_UNSUPPORTED");
            if (change.action()!=null && !change.action().additionalNotes().isEmpty()) {
                var hashes = new java.util.ArrayList<String>();
                hashes.add(evidence);
                for (var note : change.action().additionalNotes())
                    hashes.add(lifecycleEvidence(c,current,new LifecycleChange(Alteration.COMMENT,note.column(),note.value()),
                            completed,"GAUSSDB_DDL_TARGET_CUT_CHANGED","GAUSSDB_DDL_DROP_COLUMN_DEPENDENCY_UNSUPPORTED"));
                evidence = Codec.sha256(Codec.encode(hashes));
            }
            actionBeforeHash = completed ? approved.actionBeforeHash() : evidence;
        } else if (change.columnDefault() != null) {
            String expression = gaussDdlColumnDefault(c,before,change.column());
            if (completed) {
                verifyGaussDefault(change.columnDefault(),expression);
                defaultBeforeHash = approved.defaultBeforeHash();
            } else defaultBeforeHash = Codec.sha256(Codec.encode(expression));
        } else if (change.varcharTypeChange()) {
            String evidence = gaussDdlVarcharEvidence(c,completed ? after : before,change,completed);
            varcharBeforeHash = completed ? approved.varcharBeforeHash() : evidence;
        } else if (change.columnRemoval()) {
            dropBeforeHash = completed ? approved.dropBeforeHash() : gaussDdlDropEvidence(c,before,change.column());
            var pair = change.dropRename();
            if (pair!=null) {
                if (completed) verifyDropRename(c,after,pair);
                else {
                    var ddl = sink.nativeSchemaChanges();
                    var relation = sink.maintenanceRelation(before);
                    dropBeforeHash = Codec.sha256(Codec.encode(Arrays.asList(dropBeforeHash,
                            gaussDdlDropEvidence(c,before,pair.from()),
                            ddl.comment(c,relation,null,"GAUSSDB_DDL_TARGET_CUT_CHANGED"),
                            ddl.comment(c,relation,pair.from(),"GAUSSDB_DDL_TARGET_CUT_CHANGED"))));
                }
            }
        } else {
            if (!change.nullableAddition() && !change.constantAddition())
                projection = reviewGaussDdlIndex(c,before,after,change,completed);
            var targetData = GaussDbDdlBatch.rows(c,sink.table(before),before.primaryKey.getFirst(),change,completed);
            if ((!change.constantAddition() || sourceRows != null) && !targetData.equals(sourceRows))
                throw new IllegalStateException("GAUSSDB_DDL_BACKFILL_UNVERIFIED");
            if (change.constantAddition()) constantRows = targetData;
            if (completed) verifyGaussDdlColumn(c,after,change);
        }
        if (dropped) return new Cut(sink.table(before),approved.identity(),null,null,
                null,null,null,actionBeforeHash,null);
        var relation = sink.nativeSchemaChanges().relationWitness(c, sink.maintenanceRelation(current),
                WitnessScope.UNPARTITIONED, "GAUSSDB_DDL_TARGET_SCOPE_INVALID");
        var identity = Arrays.asList(relation.object(), relation.server(), relation.database(),
                target.transactionId, target.transactionHash);
        return new Cut(sink.table(before),Codec.sha256(Codec.encode(identity)),projection,constantRows,
                defaultBeforeHash,varcharBeforeHash,dropBeforeHash,actionBeforeHash,null);
    }

    private void verifyLifecycleTableRename(Connection c, TableSchema before, TableSchema after, boolean completed) throws SQLException {
        if (!sink.includes(after) || !sink.destination(before).equals(sink.destination(after))
                || sink.explicitRoute(before) || sink.explicitRoute(after)
                || !sink.targetName(before).equals(before.name) || !sink.targetName(after).equals(after.name)
                || before.name.equals(after.name) || sink.reservedTable(after.name))
            throw new IllegalStateException("GAUSSDB_DDL_TARGET_SCOPE_INVALID");
        requireLifecycleTableAbsent(c,completed ? before : after);
    }

    private void requireLifecycleTableAbsent(Connection c, TableSchema table) throws SQLException {
        if (sink.nativeSchemaChanges().relationExists(c, sink.maintenanceRelation(table)))
            throw new IllegalStateException("GAUSSDB_DDL_TARGET_CUT_CHANGED");
    }

    private String lifecycleEvidence(Connection c, TableSchema schema, LifecycleChange change, boolean completed,
                                     String cutChanged, String columnDependencyCode) throws Exception {
        return switch (change.alteration()) {
            case COLUMN_RENAME -> sink.nativeSchemaChanges().columnDropEvidence(c,sink.maintenanceRelation(schema),
                    completed ? change.value() : change.name(), columnDependencyCode);
            case COLUMN_SET_NOT_NULL, COLUMN_DROP_NOT_NULL -> {
                boolean nullable = schema.columns.get(schema.column(change.name())).nullable;
                if (sink.nativeSchemaChanges().columnNullable(c, sink.maintenanceRelation(schema), change.name(),
                        cutChanged) != nullable)
                    throw new IllegalStateException(cutChanged);
                yield Codec.sha256(Boolean.toString(nullable));
            }
            case TABLE_RENAME, TABLE_DROP -> {
                sink.verifySchemaOwnership(c,schema,false);
                if (completed && change.alteration()==Alteration.TABLE_DROP)
                    requireLifecycleTableAbsent(c,schema);
                yield Codec.sha256(sink.table(schema));
            }
            case COMMENT -> {
                String comment = sink.nativeSchemaChanges().comment(c, sink.maintenanceRelation(schema), change.name(),
                        cutChanged);
                if (completed && !Objects.equals(change.value(), comment))
                    throw new IllegalStateException(cutChanged);
                yield Codec.sha256(Codec.encode(comment));
            }
            case INDEX_REBUILD -> Codec.sha256(sink.verifyReviewedIndex(c,schema,sink.reviewedIndexProjection(schema,change.name()),true));
            case TABLE_TRUNCATE -> {
                sink.verifySchemaOwnership(c,schema,false);
                boolean hasRows = sink.nativeSchemaChanges().tableHasRows(c, sink.maintenanceRelation(schema),
                        cutChanged);
                if (completed && hasRows) throw new IllegalStateException(cutChanged);
                yield Codec.sha256(Boolean.toString(hasRows));
            }
            default -> throw new IllegalStateException(cutChanged);
        };
    }

    private Cut reviewPair(Connection c,TableSchema table,GaussDbDdlBatch.Change change,JsonNode indexed,
                           boolean completed,Cut approved) throws SQLException {
        String conflict = "GAUSSDB_DDL_TARGET_CUT_CHANGED";
        var ddl = sink.nativeSchemaChanges();
        var relation = sink.maintenanceRelation(table);
        String former = change.action().replacement();
        ddl.requireUniqueConstraintRemoved(c,relation,former,change.column(),"GAUSSDB_DDL_TARGET_CONSTRAINT_REVIEW_REQUIRED");
        JsonNode old = null;
        String identity = null;
        if (change.action().kind()==GaussDbDdlBatch.ActionKind.INDEX_REPLACE) {
            old = uniqueProjection(table,former,change.column());
            if (!"DOWNGRADE_UNIQUE".equals(old.path("action").asText())) throw new IllegalStateException(conflict);
            identity = sink.verifyReviewedIndex(c,table,old,!completed);
        }
        String comment = change.comment()==null ? null : ddl.comment(c,relation,change.column(),conflict);
        if (completed && !Objects.equals(change.comment(),comment)) throw new IllegalStateException(conflict);
        String evidence = completed ? approved.actionBeforeHash() : Codec.sha256(Codec.encode(Arrays.asList(identity,comment)));
        return new Cut(indexed.path("relation").asText(),indexed.path("nativeCutSha256").asText(),old,
                null,null,null,null,evidence,indexed);
    }

    private JsonNode reviewGaussDdlIndex(Connection c, TableSchema before, TableSchema after,
                                                     GaussDbDdlBatch.Change change,
                                                     boolean completed) throws SQLException {
        sink.nativeSchemaChanges().requireUniqueConstraintRemoved(c, sink.maintenanceRelation(before), change.formerConstraint(),
                change.baseColumn(), "GAUSSDB_DDL_TARGET_CONSTRAINT_REVIEW_REQUIRED");
        JsonNode projection = uniqueProjection(after,change.index(),change.column());
        sink.verifyReviewedIndex(c, before, projection, completed);
        return projection;
    }

    private JsonNode uniqueProjection(TableSchema after,String name,String column) {
        var indexModel = Codec.decode(Codec.encode(after),TableSchema.class);
        var newIndex = new TableSchema.Index();
        newIndex.name=name;
        newIndex.columns.add(column);
        newIndex.unique=true;
        indexModel.indexes.add(newIndex);
        return sink.schemaIndexes(indexModel).getLast();
    }

    private void verifyGaussDdlColumn(Connection c, TableSchema after,
                                      GaussDbDdlBatch.Change change) throws Exception {
        for (var column:change.additions())
            sink.nativeSchemaChanges().verifyColumnAddition(c, sink.maintenanceRelation(after), column.column(),
                    change.nullableAddition(), column.comment(), change.defaultInteger(), "GAUSSDB_DDL_TARGET_CUT_CHANGED");
    }

    private String gaussDdlColumnDefault(Connection c, TableSchema table, String column) throws SQLException {
        return sink.nativeSchemaChanges().integerDefault(c, sink.maintenanceRelation(table), column,
                "GAUSSDB_DDL_DEFAULT_TYPE_UNSUPPORTED");
    }

    private void verifyGaussDefault(GaussDbDdlBatch.ColumnDefault change, String expression) {
        Long value = change.integerValue() == null ? null : Long.valueOf(change.integerValue());
        if (!sink.nativeSchemaChanges().integerDefaultMatches(value, expression))
            throw new IllegalStateException("GAUSSDB_DDL_TARGET_CUT_CHANGED");
    }

    private String gaussDdlVarcharEvidence(Connection c, TableSchema table, GaussDbDdlBatch.Change change,
                                           boolean completed) throws SQLException {
        var evidence = new java.util.ArrayList<String>();
        for (var column : change.widenings()) {
            long width = table.columns.get(table.column(column.column())).length;
            evidence.add(sink.nativeSchemaChanges().varcharEvidence(c, sink.maintenanceRelation(table), column.column(), width,
                    completed ? column.comment() : null, "GAUSSDB_DDL_TARGET_CUT_CHANGED"));
        }
        return evidence.size()==1 ? evidence.getFirst() : Codec.sha256(Codec.encode(evidence));
    }

    String gaussDdlDropEvidence(Connection c, TableSchema table, String column) throws SQLException {
        return sink.nativeSchemaChanges().columnDropEvidence(c, sink.maintenanceRelation(table), column,
                "GAUSSDB_DDL_DROP_COLUMN_DEPENDENCY_UNSUPPORTED");
    }

    private void verifyDropRename(Connection c, TableSchema after, GaussDbDdlBatch.DropRename pair) throws SQLException {
        var ddl = sink.nativeSchemaChanges();
        var relation = sink.maintenanceRelation(after);
        String code = "GAUSSDB_DDL_TARGET_CUT_CHANGED";
        if (!Objects.equals(pair.tableComment(),ddl.comment(c,relation,null,code))
                || !Objects.equals(pair.columnComment(),ddl.comment(c,relation,pair.to(),code)))
            throw new IllegalStateException(code);
    }

    void apply(Connection c, TableSchema before, TableSchema after, Cut destination,
                       GaussDbDdlBatch.Change change) throws Exception {
        sink.verifySchemaDependencies(c,before);
        if (destination.indexAction()!=null) {
            participant.apply(before,after,GaussDbDdlBatch.targetIndex(change),destination.indexAction());
            if (change.pairedIndex()) {
                var ddl = sink.nativeSchemaChanges();
                var target = sink.maintenanceRelation(before);
                if (destination.index()!=null)
                    ddl.alter(c,target,Alteration.INDEX_DROP,destination.index().path("targetName").asText(),null);
                if (change.comment()!=null) ddl.alter(c,target,Alteration.COMMENT,change.column(),change.comment());
                reviewPair(c,before,change,destination.indexAction(),true,destination);
            }
            return;
        }
        var lifecycle = GaussDbDdlBatch.targetLifecycle(change);
        if (change.action()!=null) {
            if (lifecycle==null) throw new IllegalStateException("GAUSSDB_DDL_BATCH_UNSUPPORTED");
            applyBinaryCheck(c,before,change);
            // All column comments share the transaction and one schema-version transition.
            for (var note : change.action().additionalNotes()) {
                sink.nativeSchemaChanges().alter(c,sink.maintenanceRelation(before),Alteration.COMMENT,note.column(),note.value());
                lifecycleEvidence(c,after,new LifecycleChange(Alteration.COMMENT,note.column(),note.value()),true,
                        "GAUSSDB_DDL_TARGET_CUT_CHANGED","GAUSSDB_DDL_DROP_COLUMN_DEPENDENCY_UNSUPPORTED");
            }
            applyLifecycleChange(c,before,after,lifecycle,"GAUSSDB_DDL_TARGET_CUT_CHANGED",
                    "GAUSSDB_DDL_DROP_COLUMN_DEPENDENCY_UNSUPPORTED");
            return;
        }
        var relation = sink.maintenanceRelation(before);
        var changes = sink.nativeSchemaChanges();
        if (change.columnRemoval()) {
            changes.dropColumn(c, relation, change.column());
            var pair = change.dropRename();
            if (pair!=null) {
                changes.alter(c,relation,Alteration.COLUMN_RENAME,pair.from(),pair.to());
                changes.alter(c,relation,Alteration.COMMENT,null,pair.tableComment());
                changes.alter(c,relation,Alteration.COMMENT,pair.to(),pair.columnComment());
                verifyDropRename(c,after,pair);
            }
            sink.validateShape(c,after);
            sink.updateMigratedSchema(c,before,after,"GAUSSDB_DDL_TARGET_CUT_CHANGED");
            return;
        }
        if (change.varcharTypeChange()) {
            for (var widening : change.widenings()) {
                String name = widening.column();
                var previous = before.columns.get(before.column(name));
                var updated = after.columns.get(after.column(name));
                changes.widenColumn(c, relation, name,
                        previous.length < updated.length ? sink.type(updated) : null, widening.comment());
            }
            gaussDdlVarcharEvidence(c,after,change,true);
            sink.validateShape(c,after);
            sink.updateMigratedSchema(c,before,after,"GAUSSDB_DDL_TARGET_CUT_CHANGED");
            return;
        }
        if (change.columnDefault() != null) {
            String value = change.columnDefault().integerValue();
            changes.setIntegerDefault(c, relation, change.column(), value == null ? null : Long.valueOf(value));
            verifyGaussDefault(change.columnDefault(),gaussDdlColumnDefault(c,after,change.column()));
            sink.validateShape(c,after);
            sink.updateMigratedSchema(c,before,after,"GAUSSDB_DDL_TARGET_CUT_CHANGED");
            return;
        }
        String backfill = !change.nullableAddition() && !change.constantAddition() ? change.baseColumn() : null;
        for (var column:change.additions())
            changes.addColumn(c, relation, new JdbcTargetSchemaChanges.AddedColumn(column.column(),
                    sink.type(after.columns.get(after.column(column.column()))), change.defaultInteger(), backfill, column.comment(), true));
        applyBinaryCheck(c,after,change);
        if (change.filteredIndex()!=null) {
            changes.createZeroFilteredIndex(c,relation,change.filteredIndex());
            changes.verifyZeroFilteredIndex(c,relation,change.filteredIndex(),true,"GAUSSDB_DDL_TARGET_CUT_CHANGED");
        }
        if (destination.index() != null) {
            sink.createIndexes(c,after,List.of(destination.index()));
            sink.verifyReviewedIndex(c,after,destination.index(),true);
        }
        verifyGaussDdlColumn(c,after,change);
        sink.validateShape(c,after);
        sink.updateMigratedSchema(c,before,after,"GAUSSDB_DDL_TARGET_CUT_CHANGED");
    }

    private void applyBinaryCheck(Connection c,TableSchema table,GaussDbDdlBatch.Change change) throws SQLException {
        if (change.binaryConstraint()==null) return;
        var changes=sink.nativeSchemaChanges();
        var relation=sink.maintenanceRelation(table);
        changes.createBinaryCheck(c,relation,change.binaryConstraint(),change.column());
        changes.verifyBinaryCheck(c,relation,change.binaryConstraint(),change.column(),true,"GAUSSDB_DDL_TARGET_CUT_CHANGED");
    }

    private void applyLifecycleChange(Connection c, TableSchema before, TableSchema after, LifecycleChange change,
                                      String cutChanged, String columnDependencyCode) throws Exception {
        var relation = sink.maintenanceRelation(before);
        var changes = sink.nativeSchemaChanges();
        switch (change.alteration()) {
            case TABLE_RENAME -> {
                verifyLifecycleTableRename(c,before,after,false);
                changes.alter(c,relation,change.alteration(),null,sink.targetName(after));
                sink.renameSchemaOwnership(c,before,after);
            }
            case INDEX_REBUILD -> changes.alter(c,relation,change.alteration(),
                    sink.reviewedIndexProjection(before,change.name()).path("targetName").asText(),null);
            default -> changes.alter(c,relation,change.alteration(),change.name(),change.value());
        }
        lifecycleEvidence(c,after,change,true,cutChanged,columnDependencyCode);
        switch (change.alteration()) {
            // Nullability was verified against the catalog without relying on cached field metadata.
            case TABLE_DROP, COLUMN_SET_NOT_NULL, COLUMN_DROP_NOT_NULL -> { }
            default -> sink.validateShape(c,after);
        }
        sink.updateMigratedSchema(c,before,after,cutChanged);
    }
}
