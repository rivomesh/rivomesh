package io.github.rivomesh.cdc;

import io.github.rivomesh.*;
import java.util.UUID;
import java.util.List;

public final class Seed {
    public static long pending(PipelineConfig config) throws Exception {
        var generation=UUID.randomUUID().toString();
        var table=new TableSchema();
        table.database="sales";table.name="orders";table.sourceEngine="GAUSSDB";
        table.id=TableSchema.identity("sales","","orders");
        var id=new TableSchema.Column();
        id.name="id";id.sourceType="20";id.type=TableSchema.Type.INT64;id.nullable=false;
        table.properties.put("pg.oid.id","20");
        table.properties.put("pg.modifier.id","-1");
        table.columns.add(id);table.primaryKey.add("id");table.validate();
        var cut=SlotCut.start(JdbcGaussDdlReplay.captureSettings(new JdbcSchemaMigrationTask(config)),generation);
        try(var journal=new JdbcJournal(config.journalSettings());
            var sink=new JdbcSink(config.targetSettings(config.targets.getFirst(),generation))) {
            journal.initialize(config.fingerprint(),generation,config.subscribers());
            var lease=journal.claim("fixture",30000);
            journal.saveSchema(lease,table);
            journal.baseline(lease,cut);
            var state=journal.beginSnapshot(lease,"source",table,cut);
            journal.appendSnapshot(lease,state,0,List.of(List.of(Cell.value("17"))));
            journal.finishSnapshot(lease,state);
            state=journal.snapshot("source",table.id);
            sink.activate(lease.epoch);
            sink.prepare(lease.epoch,table);
            sink.beginSnapshot(lease.epoch,table,state);
            var part=journal.snapshotParts("source",table.id,state.snapshotId,0,1).getFirst();
            sink.snapshotPart(lease.epoch,table,state.snapshotId,part);
            sink.finishSnapshot(lease.epoch,table,state);
            journal.acknowledgeSnapshot(lease,"target-1",state);
            journal.failPipeline(lease,"GAUSSDB_DDL_REQUIRES_PLAN");
            return ((Number)journal.status().get("errorGeneration")).longValue();
        }
    }
}
