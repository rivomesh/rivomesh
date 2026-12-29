package io.github.rivomesh.platform;

import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class WorkerProductEnvironmentTest {
    @Test void onlyThePinnedGaussWorkerSeesItsOwnRoute() throws Exception {
        String key="RIVOMESH_GAUSSDB_CDC_PRIMARY_ROUTES";
        String first="a|slot|old:8000/test|123|1|10|new:8000";
        var parent=Map.of(key,first+";a2|slot|other:8000/test|456|1|13|peer:8000");
        String yaml="formatVersion: 1\npipelineId: a\nsource:\n  type: GAUSSDB\n";
        assertEquals(first,TaskWorker.Jvm.environment(parent,yaml,Set.of()).get(key));
        assertFalse(TaskWorker.Jvm.environment(parent,yaml,Set.of(key)).containsKey(key));
        assertFalse(TaskWorker.Jvm.environment(parent,yaml.replace("GAUSSDB","MYSQL"),Set.of()).containsKey(key));
        assertFalse(TaskWorker.Jvm.environment(parent,yaml.replace("Id: a","Id: b"),Set.of()).containsKey(key));
    }

    @Test void decoderCountIsScopedToTheSourceWorker() throws Exception {
        String key="RIVOMESH_GAUSSDB_PARALLEL_DECODE_NUM";
        var parent=Map.of(key,"3");
        String yaml="formatVersion: 1\nsource:\n  type: GAUSSDB\n";
        assertEquals("3",TaskWorker.Jvm.environment(parent,yaml,Set.of()).get(key));
        assertFalse(TaskWorker.Jvm.environment(parent,yaml,Set.of(key)).containsKey(key));
        assertFalse(TaskWorker.Jvm.environment(parent,yaml.replace("GAUSSDB","MYSQL"),Set.of()).containsKey(key));
        assertThrows(IllegalArgumentException.class,()->TaskWorker.Jvm.environment(Map.of(key,"21"),yaml,Set.of()));
    }

    @Test void gbaseExportDirectoryIsAvailableOnlyToTheMatchingWorkerProfile() throws Exception {
        String key=io.github.rivomesh.cdc.AnalyticalTargetV1.product("GBASE_8A").baselineEnvironment();
        var parent=Map.of(key,"/seeds");
        String baseline="""
                formatVersion: 1
                pipelineId: data-flow
                targets:
                  - product: GBASE_8A
                    syncMode: INCREMENTAL_ONLY
                    gbase8a:
                      exportBaseline:
                        file: orders.psv
                """;
        assertEquals("/seeds",TaskWorker.Jvm.environment(parent,baseline,Set.of()).get(key));
        assertFalse(TaskWorker.Jvm.environment(parent,baseline,Set.of(key)).containsKey(key));
        assertFalse(TaskWorker.Jvm.environment(parent,baseline.replace("INCREMENTAL_ONLY","SNAPSHOT_ONLY"),Set.of()).containsKey(key));
        assertFalse(TaskWorker.Jvm.environment(parent,baseline.replace("GBASE_8A","POSTGRESQL"),Set.of()).containsKey(key));
        assertEquals("WORKER_ENVIRONMENT_DENIED",assertThrows(IllegalArgumentException.class,
                ()->TaskWorker.Jvm.environment(parent,baseline+"source:\n  password: ${"+key+"}\n",Set.of())).getMessage());
    }
    @Test void rabbitStreamCaIsAvailableOnlyToTlsWorkers() throws Exception {
        String key = io.github.rivomesh.transport.rabbitstream.RabbitStreamIngress.CA_PEM_ENV;
        var parent = Map.of(key, "/fixture/ca.pem");
        String header = "formatVersion: 1\npipelineId: stream-fixture\n";
        String sink = header + "targets:\n - product: RABBITMQ_STREAM\n   url: rabbitmq-stream+tls://broker:5551\n";
        String source = header + "source:\n type: RABBITMQ_STREAM\n rabbitStream:\n  tls: true\n";
        assertEquals("/fixture/ca.pem", TaskWorker.Jvm.environment(parent, sink, Set.of()).get(key));
        assertEquals("/fixture/ca.pem", TaskWorker.Jvm.environment(parent, source, Set.of()).get(key));
        assertFalse(TaskWorker.Jvm.environment(parent, sink.replace("+tls", ""), Set.of()).containsKey(key));
        assertFalse(TaskWorker.Jvm.environment(parent, sink, Set.of(key)).containsKey(key));
        assertThrows(IllegalArgumentException.class, () -> TaskWorker.Jvm.environment(parent,
                source + " password: ${" + key + "}\n", Set.of()));
    }
}
