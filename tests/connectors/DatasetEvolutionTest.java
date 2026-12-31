package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.cdc.routing.*;
import io.github.rivomesh.cdc.routing.DatasetDiscovery.Mode;
import io.github.rivomesh.cdc.routing.LogicalDataset.*;
import io.github.rivomesh.cdc.routing.TargetLayout.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import java.util.*;
import static io.github.rivomesh.cdc.DatasetDeliveryTest.*;
import static org.junit.jupiter.api.Assertions.*;

class DatasetEvolutionTest {
    @TempDir Path dir;
    final List<TableSchema> tables = List.of(table("orders_00"),table("orders_01"),table("orders_02"));

    PipelineConfig version(int revision,int buckets,int inputs) {
        var config = new PipelineConfig();
        config.pipelineId="orders_v"+revision;
        config.source.clusterId="source";
        config.source.username="reader";
        config.databases=List.of("sales");
        var target=new PipelineConfig.Target();
        target.setProductId("H2");
        target.id="fast";
        target.url="jdbc:h2:file:"+dir.resolve(config.pipelineId)+";WRITE_DELAY=0";
        target.username="";
        target.password="";
        target.mappings.put("sales","sales_replica");
        config.targets.add(target);
        var names=tables.stream().limit(inputs).map(t->new SourceSelection("source","sales","",t.name)).toList();
        var rule=new RuleCompiler.Definition("MODULO",1,Codec.JSON.valueToTree(Map.of("field","tenant","buckets",buckets)));
        var dataset=new LogicalDataset("orders",names,MergeMode.KEYED_MERGE,Distribution.SHARDED,rule);
        var bindings=new ArrayList<Binding>();
        for (int i=0;i<buckets;i++) bindings.add(new Binding(List.of(""+i),new Location("fast","","sales_replica","orders"+i,"")));
        config.datasetRouting=new DatasetRouting(revision,dataset,bindings,null,null);
        return config;
    }

    @Test void disabledRoutingReopensTheOriginalJournalAndOmitsTheSetting() throws Exception {
        var config=version(1,2,2);
        var advanced=config.datasetRouting;
        config.datasetRouting=null;
        var target=config.targets.getFirst();
        target.setProductId("POSTGRESQL");
        target.url="jdbc:postgresql://127.0.0.1:5432/postgres";
        target.username="postgres";
        config.validate();
        // Built from the original f4b7f09e PipelineConfig with this same task.
        String legacy="c1e671e7111d79cfcbdc39ba04323351f9816faca51fe28188277611c41ef947";
        assertFalse(Codec.JSON.valueToTree(config).has("datasetRouting"));
        assertEquals(legacy,config.fingerprint());
        var db=new FanoutDispatcherTest();
        db.directory=dir;
        var settings=db.journal();
        settings.pipelineId=config.pipelineId;
        try (var journal=new JdbcJournal(settings)) {
            journal.initialize(legacy,"generation",config.subscribers());
        }
        try (var journal=new JdbcJournal(settings)) {
            journal.verifyIdentity(config.fingerprint(),config.subscribers());
            config.datasetRouting=advanced;
            assertThrows(IllegalStateException.class,()->journal.verifyIdentity(config.fingerprint(),config.subscribers()));
            assertThrows(IllegalArgumentException.class,()->io.github.rivomesh.PipelineValidationBarrier.open(
                    config,Set.of("fast"),1000,1000));
        }
    }

    @Test void discoveryFreezesOnlyCompatibleNewInputsOnce() {
        var config=version(1,2,2);
        for (var query:List.of(new DatasetDiscovery("source","sales","",Mode.PREFIX,"orders_",null,null),
                new DatasetDiscovery("source","sales","",Mode.GLOB,"ord*rs_??",null,null),
                new DatasetDiscovery("source","sales","",Mode.REGEX,"^orders_[0-9]{2}$",null,null),
                new DatasetDiscovery("source","sales","",Mode.NUMBERED,"orders_",0,2))) {
            var before=config.datasetRouting;
            var preview=query.preview(config,tables);
            assertEquals(1,preview.additions().size());
            assertEquals("orders_02",preview.additions().getFirst().table());
            assertEquals(2,preview.proposal().revision());
            assertSame(before,config.datasetRouting);
            config.datasetRouting=preview.proposal();
            var repeated=query.preview(config,tables.reversed());
            assertTrue(repeated.additions().isEmpty());
            assertEquals(preview.reference(),repeated.reference());
            config.datasetRouting=before;
        }
        assertThrows(IllegalArgumentException.class,()->new DatasetDiscovery("source","sales","",Mode.REGEX,"^(x+)+$",null,null));
        tables.getLast().columns.getLast().type=TableSchema.Type.STRING;
        var all=new DatasetDiscovery("source","sales","",Mode.GLOB,"*",null,null);
        assertThrows(IllegalArgumentException.class,()->all.preview(config,tables));
    }

}
