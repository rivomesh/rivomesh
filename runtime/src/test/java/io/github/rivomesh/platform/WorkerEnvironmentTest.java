package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import static org.junit.jupiter.api.Assertions.*;

class WorkerEnvironmentTest {
    @Test void gbaseExportDirectoryIsAvailableOnlyToTheMatchingWorkerProfile() throws Exception {
        String key=io.github.rivomesh.cdc.Gbase8aMaterializer.EXPORT_BASELINE_DIRECTORY_ENV;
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

    @TempDir Path directory;
    public static final class Probe {
        public static void main(String[] args)throws Exception{
            Map<String,Boolean> result=new LinkedHashMap<>();for(String key:Arrays.asList("TASK_PASSWORD","OTHER_TASK","UNUSED_TASK","CONTROLLER_SECRET","RIVOMESH_CONTROL_PASSWORD","RIVOMESH_TOKEN","JAVA_TOOL_OPTIONS"))result.put(key,System.getenv(key)!=null);
            Files.write(Paths.get(args[1]).resolveSibling("probe.json"),Model.JSON.writeValueAsBytes(result));
        }
    }
    public static final class ControllerPipeProbe {
        public static void main(String[] args) throws Exception {
            ManagedWorkerLifetime.monitorController();
            Files.createFile(Path.of(args[0]));
            new java.util.concurrent.CountDownLatch(1).await();
        }
    }

    public static final class RuntimeSampleProbe {
        public static void main(String[] args) throws Exception {
            JvmTelemetry.startManagedWorkerSampler();
            System.err.println("PIPELINE_DIAGNOSTIC CLEAR");
            new java.util.concurrent.CountDownLatch(1).await();
        }
    }

    @Test
    void managedChildSendsJvmMetricsAndReadinessOverItsPrivateOutputPipe() throws Exception {
        Path config = directory.resolve("runtime-sample.yml");
        Files.writeString(config, "formatVersion: 1\npipelineId: runtime-sample\n");
        var worker = new TaskWorker.Jvm(config, directory.resolve("runtime-sample.log"), 96,
                Set.of(), Map.of(), RuntimeSampleProbe.class.getName());
        try {
            PlatformTest.await(() -> worker.jvmSample() != null && worker.readyAt() != null);
            assertTrue(worker.jvmSample().heapMax() > 0);
            assertTrue(worker.jvmSample().threads() > 0);
            assertTrue(worker.jvmSample().uptimeMillis() >= 0);
            assertDoesNotThrow(() -> UUID.fromString(worker.jvmSample().epoch()));
        } finally {
            worker.stop();
        }
    }

    @Test void childFencesItselfWhenItsControllerPipeCloses() throws Exception {
        var started = directory.resolve("child-started");
        String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        var child = new ProcessBuilder(TaskWorker.Jvm.javaExecutable().toString(), "-Xmx64m",
                "-D" + ManagedWorkerLifetime.CONTROLLER_PIPE + "=true", "-cp", classpath,
                ControllerPipeProbe.class.getName(), started.toString()).start();
        try {
            long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(10);
            while (!Files.isRegularFile(started) && child.isAlive() && System.nanoTime() < deadline) Thread.sleep(20);
            assertTrue(Files.isRegularFile(started));
            assertTrue(child.isAlive());
            child.getOutputStream().close();
            assertTrue(child.waitFor(10, java.util.concurrent.TimeUnit.SECONDS));
            assertEquals(ManagedWorkerLifetime.CONTROLLER_LOST, child.exitValue());
        } finally {
            child.destroyForcibly();
        }
    }

    @Test void actualChildReceivesOnlyReferencedTaskValuesAndEssentialOsSettings()throws Exception{
        Path config=directory.resolve("worker.yml"),log=directory.resolve("worker.log");Files.write(config,"password: ${TASK_PASSWORD}\n".getBytes(StandardCharsets.UTF_8));
        Map<String,String> parent=new LinkedHashMap<>(System.getenv());parent.put("TASK_PASSWORD","task-private-value");parent.put("CONTROLLER_SECRET","controller-private-value");parent.put("RIVOMESH_CONTROL_PASSWORD","control-private-value");parent.put("RIVOMESH_TOKEN","management-private-value");parent.put("JAVA_TOOL_OPTIONS","-Dcontroller.only=true");
        TaskWorker worker=new TaskWorker.Jvm(config,log,128,Collections.singleton("CONTROLLER_SECRET"),parent,Probe.class.getName());try{long deadline=System.nanoTime()+java.util.concurrent.TimeUnit.SECONDS.toNanos(30);while(worker.alive()&&System.nanoTime()<deadline)Thread.sleep(50);assertFalse(worker.alive(),"Child JVM did not finish within30seconds");assertEquals(0,worker.exitCode());com.fasterxml.jackson.databind.JsonNode flags=Model.JSON.readTree(Files.readAllBytes(directory.resolve("probe.json")));assertTrue(flags.path("TASK_PASSWORD").asBoolean());for(String key:Arrays.asList("CONTROLLER_SECRET","RIVOMESH_CONTROL_PASSWORD","RIVOMESH_TOKEN","JAVA_TOOL_OPTIONS"))assertFalse(flags.path(key).asBoolean());}finally{worker.stop();}
    }
    @Test void controllerCredentialReferencesAreRejectedInsteadOfCopied()throws Exception{
        Map<String,String> env=Collections.singletonMap("CUSTOM_ADMIN_TOKEN","private-value");
        assertFalse(TaskWorker.Jvm.environment(Collections.singletonMap("HOME","private-value"),"",Collections.singleton("HOME")).containsKey("HOME"));
        for(String key:Arrays.asList("CUSTOM_ADMIN_TOKEN","RIVOMESH_CONTROL_PASSWORD","RIVOMESH_TOKEN","RIVOMESH_PREVIEW_TOKEN"))assertEquals("WORKER_ENVIRONMENT_DENIED",assertThrows(IllegalArgumentException.class,()->TaskWorker.Jvm.environment(env,"password: ${"+key+"}",Collections.singleton("CUSTOM_ADMIN_TOKEN"))).getMessage());
    }
    @Test void explicitlyGrantedTasksGetOnlyTheirUsedReferencesInActualSeparateWorkers()throws Exception{
        Map<String,String> parent=new LinkedHashMap<>(System.getenv());
        parent.put("TASK_PASSWORD","one");parent.put("OTHER_TASK","two");parent.put("UNUSED_TASK","unused");
        parent.put("CONTROLLER_SECRET","controller");
        Map<String,List<String>> grants=Map.of("one",List.of("TASK_PASSWORD","UNUSED_TASK"),"two",List.of("OTHER_TASK"));
        Set<String> protectedNames=Set.of("CONTROLLER_SECRET");
        WorkerSecretReferences.validate(grants,protectedNames);
        for(String task:List.of("one","two")){
            String name=task.equals("one")?"TASK_PASSWORD":"OTHER_TASK";
            Path config=directory.resolve(task+".yml");
            Files.writeString(config,"formatVersion: 1\npipelineId: "+task+"\n# ${CONTROLLER_SECRET}\nsource:\n  password: ${"+name+"}\n");
            TaskWorker worker=new TaskWorker.Jvm(config,directory.resolve(task+".log"),128,protectedNames,grants,parent,Probe.class.getName());
            try{
                long deadline=System.nanoTime()+java.util.concurrent.TimeUnit.SECONDS.toNanos(30);
                while(worker.alive()&&System.nanoTime()<deadline)Thread.sleep(50);
                assertFalse(worker.alive());
                assertEquals(0,worker.exitCode());
                var flags=Model.JSON.readTree(Files.readAllBytes(directory.resolve("probe.json")));
                assertTrue(flags.path(name).asBoolean());
                assertFalse(flags.path(task.equals("one")?"OTHER_TASK":"TASK_PASSWORD").asBoolean());
                assertFalse(flags.path("UNUSED_TASK").asBoolean());
                assertFalse(flags.path("CONTROLLER_SECRET").asBoolean());
            }finally{worker.stop();}
        }
    }
    @Test void oracleSourcePasswordReferencesUseTaskGrants()throws Exception{
        String config="formatVersion: 1\npipelineId: oracle\nsource:\n  type: ORACLE\n  oracle:\n"
                +"    root:\n      password: ${ROOT_PASSWORD}\n    pdb:\n      password: ${PDB_PASSWORD}";
        Set<String> names=Set.of("ROOT_PASSWORD","PDB_PASSWORD");
        assertEquals(names,WorkerSecretReferences.permitted(config,Map.of("oracle",List.copyOf(names))));
    }
    @Test void configuredGrantsCannotExposeProcessOverrides() {
        for(String name:List.of("JAVA_TOOL_OPTIONS","JDK_JAVA_OPTIONS","_JAVA_OPTIONS","CLASSPATH","LD_PRELOAD","DYLD_INSERT_LIBRARIES"))
            assertEquals("WORKER_SECRET_POLICY_INVALID",assertThrows(IllegalArgumentException.class,
                    ()->WorkerSecretReferences.validate(Map.of("task",List.of(name)),Set.of())).getMessage());
    }
    @Test void taskIdentityAndAnotherTaskReferenceCannotUseGrantedValues()throws Exception{
        Map<String,List<String>> grants=Map.of("job",List.of("ALLOWED"),"other",List.of("OTHER"));
        for(String document:List.of("formatVersion: 1\npipelineId: job\nsource:\n  password: ${OTHER}",
                "formatVersion: 1\npipelineId: job\nnodeId: ${ALLOWED}",
                "formatVersion: 1\npipelineId: job\ntargets:\n - id: ${ALLOWED}")){
            assertEquals("WORKER_SECRET_REFERENCE_DENIED",assertThrows(IllegalArgumentException.class,
                    ()->TaskWorker.Jvm.environment(Map.of("ALLOWED","value","OTHER","private"),document,Set.of(),grants)).getMessage());
        }
        assertEquals("WORKER_SECRET_REFERENCE_UNSET",assertThrows(IllegalArgumentException.class,
                ()->TaskWorker.Jvm.environment(Map.of(),"formatVersion: 1\npipelineId: job\ntargets:\n - password: ${ALLOWED}",Set.of(),grants)).getMessage());
    }
}
