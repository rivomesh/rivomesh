package io.github.rivomesh.platform;

import io.github.rivomesh.cdc.LocalJournalCheckpointRecovery;
import io.github.rivomesh.cdc.SnapshotFiles;
import io.github.rivomesh.FailureDiagnostics;
import io.github.rivomesh.GaussDbCnSlots;
import java.io.*;
import java.nio.file.*;
import java.util.concurrent.TimeUnit;
import java.util.*;
import java.util.regex.*;
import java.nio.charset.StandardCharsets;
import java.time.Instant;

/** Separate JVMs bound heap and isolate source failures between independent task configurations. */
public interface TaskWorker {
    boolean alive();
    int exitCode();
    void stop() throws Exception;
    default void requestStop() {}
    default void fence() { requestStop(); }
    default Diagnostic diagnostic(){return null;}
    default JvmTelemetry.Sample jvmSample(){return null;}
    default Instant readyAt(){return null;}

    final class Diagnostic {
        final io.github.rivomesh.cdc.PipelineFailure.Phase phase;
        final String code;
        Diagnostic(io.github.rivomesh.cdc.PipelineFailure.Phase phase,String code){
            this.phase=phase;
            this.code=code;
        }
    }
    interface Factory {
        TaskWorker start(Path config, Path log, int heapMiB) throws Exception;
        default TaskWorker start(Path config,Path log,int heapMiB,io.github.rivomesh.cdc.KafkaPhysicalReceipt.Grant grant)throws Exception{
            if(grant!=null)throw new IllegalStateException("KAFKA_PHYSICAL_WORKER_REQUIRED");
            return start(config,log,heapMiB);
        }
        default TaskWorker start(Path config,Path log,int heapMiB,io.github.rivomesh.cdc.KafkaPhysicalReceipt.Grant grant,
                                 String uncheckedGaussTask)throws Exception{
            if (uncheckedGaussTask != null) throw new IllegalStateException("GAUSSDB_CDC_CN_DN_OVERRIDE_WORKER_REQUIRED");
            return start(config,log,heapMiB,grant);
        }
    }

    final class Jvm implements TaskWorker {
        private final Process process;
        private final Thread output;
        private volatile long stopRequested;
        private volatile Diagnostic diagnostic;
        private final String processEpoch = UUID.randomUUID().toString();
        private volatile JvmTelemetry.Sample jvmSample;
        private volatile Instant readyAt;
        private static final int DIAGNOSTIC_LINE_LIMIT=8192;
        private static final String DIAGNOSTIC_PREFIX="PIPELINE_DIAGNOSTIC ";
        private static final Pattern DIAGNOSTIC=Pattern.compile("([A-Z_]{1,32}) ([A-Z][A-Z0-9_]{1,127})");
        public Jvm(Path config, Path log, int heapMiB) throws Exception {this(config,log,heapMiB,Collections.emptySet());}
        Jvm(Path config,Path log,int heapMiB,Set<String> protectedNames)throws Exception{this(config,log,heapMiB,protectedNames,null);}
        Jvm(Path config,Path log,int heapMiB,Set<String> protectedNames,Map<String,List<String>> grants)throws Exception{
            this(config,log,heapMiB,protectedNames,grants,System.getenv(),"io.github.rivomesh.Main");
        }
        Jvm(Path config,Path log,int heapMiB,Set<String> protectedNames,Map<String,String> parent,String main)throws Exception{
            this(config,log,heapMiB,protectedNames,null,parent,main);
        }
        Jvm(Path config,Path log,int heapMiB,Set<String> protectedNames,Map<String,List<String>> grants,
            Map<String,String> parent,String main)throws Exception{
            this(config,log,heapMiB,protectedNames,grants,parent,main,null,null,false,null);
        }
        static Factory factory(PlatformConfig deployment){
            return new Factory(){
                @Override public TaskWorker start(Path config,Path log,int heapMiB)throws Exception{return start(config,log,heapMiB,null);}
                @Override public TaskWorker start(Path config,Path log,int heapMiB,io.github.rivomesh.cdc.KafkaPhysicalReceipt.Grant grant)throws Exception{
                    return start(config,log,heapMiB,grant,null);
                }
                @Override public TaskWorker start(Path config,Path log,int heapMiB,io.github.rivomesh.cdc.KafkaPhysicalReceipt.Grant grant,
                                                  String uncheckedGaussTask)throws Exception{
                    return new Jvm(config,log,heapMiB,deployment.protectedEnvironment,deployment.workerSecretReferences,
                            deployment.workerEnvironment(),"io.github.rivomesh.Main",grant,deployment.dataReplicaWorker,
                            deployment.cluster!=null&&deployment.cluster.ratis!=null,uncheckedGaussTask);
                }
            };
        }
        static Path javaExecutable(){return Paths.get(System.getProperty("java.home"),"bin","java");}
        private Jvm(Path config,Path log,int heapMiB,Set<String> protectedNames,Map<String,List<String>> grants,
                    Map<String,String> parent,String main,io.github.rivomesh.cdc.KafkaPhysicalReceipt.Grant grant,
                    RatisDataArchiveCommand.WorkerProfile replica,boolean requireController,String uncheckedGaussTask)throws Exception{
            String cp = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
            byte[] projection=PrivateFiles.read(config,1024*1024);
            String definition=new String(projection,StandardCharsets.UTF_8);
            Map<String,String> environment=environment(parent,definition,protectedNames,grants);
            var command = new ArrayList<>(List.of(javaExecutable().toString(), "-Xmx" + heapMiB + "m",
                    "-XX:ActiveProcessorCount=" + Runtime.getRuntime().availableProcessors()));
            command.add("-D" + JvmTelemetry.WORKER_SAMPLING + "=true");
            if(requireController)command.add("-D"+ManagedWorkerLifetime.CONTROLLER_PIPE+"=true");
            if (uncheckedGaussTask != null) {
                if (!uncheckedGaussTask.equals(TaskDefinition.yamlTaskId(definition)))
                    throw new IllegalStateException("GAUSSDB_CDC_CN_DN_RISK_SCOPE_CHANGED");
                command.add("-D"+GaussDbCnSlots.ALLOW_DENIED_DN_CHECK_TASK+"="+uncheckedGaussTask);
            }
            command.addAll(List.of("-cp", cp, main));
            var journal = replica == null ? null : WorkerSecretReferences.taskDocument(definition).path("journal");
            if (journal != null && journal.path("replicateLocalJournal").asBoolean()) {
                environment.put(replica.keyVariable(), replica.encodedKey());
                String mode = journal.path("automaticFailover").asBoolean() ? "ratis-data-supervise" : "ratis-data-run";
                command.addAll(List.of(mode, replica.path()));
            } else {
                command.add("run");
            }
            command.add(config.toAbsolutePath().toString());
            ProcessBuilder builder = new ProcessBuilder(command).redirectErrorStream(true);
            if(grant!=null){
                if(!io.github.rivomesh.cdc.Codec.sha256(projection).equals(grant.scope().workerProjectionSha256()))
                    throw new IllegalStateException("KAFKA_PHYSICAL_WORKER_PROJECTION_CHANGED");
                environment.put(io.github.rivomesh.cdc.KafkaPhysicalReceipt.GRANT_ENV,grant.encode());
            }
            builder.environment().clear();builder.environment().putAll(environment);process=builder.start();
            output = new Thread(() -> {
                try (InputStream in = process.getInputStream()) {
                    byte[] buffer = new byte[8192]; int n;
                    StringBuilder line=new StringBuilder();
                    while ((n = in.read(buffer)) >= 0) {
                        for(int i=0;i<n;i++){
                            if(buffer[i]=='\n'){
                                observeDiagnostic(line,log);
                                line.setLength(0);
                            }else if(line.length()<DIAGNOSTIC_LINE_LIMIT)line.append((char)buffer[i]);
                        }
                        if (Files.exists(log) && Files.size(log) + n > 8L * 1024 * 1024)
                            Files.move(log, log.resolveSibling(log.getFileName()+".1"), StandardCopyOption.REPLACE_EXISTING);
                        try (OutputStream out = Files.newOutputStream(log, StandardOpenOption.CREATE, StandardOpenOption.APPEND)) { PrivateFiles.ownerOnly(log); out.write(buffer,0,n); }
                    }
                } catch (IOException ignored) {
                    // Losing log storage cannot leave an unobserved worker consuming unbounded output.
                    process.destroy();
                }
            }, "task-log-" + config.getFileName());
            output.setDaemon(true); output.start();
        }
        @Override public Diagnostic diagnostic(){return diagnostic;}
        @Override public JvmTelemetry.Sample jvmSample(){return jvmSample;}
        @Override public Instant readyAt(){return readyAt;}

        private void observeDiagnostic(CharSequence line,Path log){
            if(line.length()==0||line.length()>=DIAGNOSTIC_LINE_LIMIT)return;
            String message=line.toString().trim();
            if(message.startsWith(FailureDiagnostics.CONTEXT_PREFIX)){
                WorkerDiagnostics.observeFailure(log,message.substring(FailureDiagnostics.CONTEXT_PREFIX.length()));
            }else if(GaussDbCnSlots.DN_CHECK_SKIPPED.equals(message)){
                WorkerDiagnostics.supervisorEvent(log,WorkerDiagnostics.Event.GAUSS_CN_DN_CHECK_SKIPPED,null);
            }else if(message.startsWith(JvmTelemetry.SAMPLE_PREFIX)){
                var sample = JvmTelemetry.read(message, Instant.now(), processEpoch);
                if (sample != null) jvmSample = sample;
            }else if(LocalJournalCheckpointRecovery.RECOVERED.equals(message))
                record(log,WorkerDiagnostics.Event.JOURNAL_CHECKPOINT_RECOVERED,null);
            else if("JOURNAL_BACKPRESSURE".equals(message))record(log,WorkerDiagnostics.Event.BACKPRESSURE,null);
            else if("JOURNAL_BACKPRESSURE_CLEARED".equals(message))record(log,WorkerDiagnostics.Event.BACKPRESSURE_CLEARED,null);
            else if(message.startsWith("PIPELINE_RETRY ")){
                try { WorkerDiagnostics.observeRetry(log,message); }
                catch (IOException unavailable) { /* The Worker can retry without a diagnostic record. */ }
            }
            else if(message.startsWith("TARGET_")){
                try{WorkerDiagnostics.observeTarget(log,message);}
                catch(IOException unavailable){/* Target diagnostics are best effort, like capture diagnostics. */}
            }else if(message.startsWith(DIAGNOSTIC_PREFIX)){
                String value=message.substring(DIAGNOSTIC_PREFIX.length());
                if("CLEAR".equals(value)){
                    diagnostic=null;
                    if (readyAt == null) readyAt = Instant.now();
                    record(log,WorkerDiagnostics.Event.CAPTURE_READY,null);
                }else{
                    Matcher match=DIAGNOSTIC.matcher(value);
                    if(match.matches())try{
                        diagnostic=new Diagnostic(io.github.rivomesh.cdc.PipelineFailure.Phase.valueOf(match.group(1)),match.group(2));
                        try { WorkerDiagnostics.captureFailure(log, diagnostic.phase, diagnostic.code); }
                        catch (IOException unavailable) { /* Keep the live diagnosis and original log. */ }
                    }catch(IllegalArgumentException invalid){/* only known phases */ }
                }
            }
        }

        private void record(Path log,WorkerDiagnostics.Event event,io.github.rivomesh.cdc.PipelineFailure.Phase phase){
            try{WorkerDiagnostics.append(log,event,phase);}
            catch(IOException unavailable){/* Preserve the existing private raw log and let the worker continue. */}
        }
        private static void forwardMountRoot(SnapshotFiles.Entry entry, Map<String,String> parent,
                                             Set<String> protectedNames, Map<String,String> target) {
            if (entry == null || entry.problem() != null) return;
            String root = entry.profile().environment();
            if (parent.containsKey(root) && !WorkerSecretReferences.protectedName(root, protectedNames))
                target.put(root, parent.get(root));
        }

        static Map<String,String> environment(Map<String,String> parent,String yaml,Set<String> protectedNames)
                throws IOException{return environment(parent,yaml,protectedNames,null);}
        static Map<String,String> environment(Map<String,String> parent,String yaml,Set<String> protectedNames,
                                              Map<String,List<String>> grants)throws IOException{
            Map<String,String> result=new LinkedHashMap<>();for(String key:Arrays.asList("PATH","HOME","LANG","LC_ALL","LC_CTYPE","TZ","TMPDIR","TEMP","TMP","SystemRoot","WINDIR"))if(parent.containsKey(key)&&!protectedNames.contains(key))result.put(key,parent.get(key));
            String seedDirectory=io.github.rivomesh.cdc.Gbase8aMaterializer.EXPORT_BASELINE_DIRECTORY_ENV;
            if(parent.containsKey(seedDirectory)&&!protectedNames.contains(seedDirectory)){
                for(var target:WorkerSecretReferences.taskDocument(yaml).path("targets")){
                    if("GBASE_8A".equals(target.path("product").asText())
                            &&"INCREMENTAL_ONLY".equals(target.path("syncMode").asText())
                            &&target.path("gbase8a").hasNonNull("exportBaseline")){
                        result.put(seedDirectory,parent.get(seedDirectory));
                        break;
                    }
                }
            }
            String parquetRoot = "RIVOMESH_PARQUET_ROOT";
            if (parent.containsKey(parquetRoot) && !WorkerSecretReferences.protectedName(parquetRoot, protectedNames)) {
                var task = WorkerSecretReferences.taskDocument(yaml);
                if ("PARQUET".equals(task.path("source").path("type").asText())
                        || java.util.stream.StreamSupport.stream(task.path("targets").spliterator(), false)
                                .anyMatch(target -> "PARQUET".equals(target.path("product").asText())))
                    result.put(parquetRoot, parent.get(parquetRoot));
            }
            if (SnapshotFiles.entries().stream().anyMatch(entry -> parent.containsKey(entry.profile().environment()))) {
                var task = WorkerSecretReferences.taskDocument(yaml);
                forwardMountRoot(SnapshotFiles.find(task.path("source").path("type").asText()), parent, protectedNames, result);
                for (var target : task.path("targets"))
                    forwardMountRoot(SnapshotFiles.find(target.path("product").asText()), parent, protectedNames, result);
            }
            String rabbitAuthority = io.github.rivomesh.transport.rabbitstream.RabbitStreamIngress.CA_PEM_ENV;
            if (parent.containsKey(rabbitAuthority) && !protectedNames.contains(rabbitAuthority)) {
                var task = WorkerSecretReferences.taskDocument(yaml);
                var source = task.path("source");
                boolean tls = "RABBITMQ_STREAM".equals(source.path("type").asText())
                        && source.path("rabbitStream").path("tls").asBoolean();
                for (var target : task.path("targets")) {
                    tls |= "RABBITMQ_STREAM".equals(target.path("product").asText())
                            && target.path("url").asText().startsWith("rabbitmq-stream+tls://");
                }
                if (tls) result.put(rabbitAuthority, parent.get(rabbitAuthority));
            }
            for(String key:WorkerSecretReferences.permitted(yaml,grants)){
                if(WorkerSecretReferences.protectedName(key,protectedNames))throw new IllegalArgumentException("WORKER_ENVIRONMENT_DENIED");
                if(parent.containsKey(key))result.put(key,parent.get(key));
                else if(grants!=null)throw new IllegalArgumentException("WORKER_SECRET_REFERENCE_UNSET");
            }return result;
        }
        public boolean alive() { return process.isAlive(); }
        public int exitCode() { return process.exitValue(); }
        public synchronized void requestStop() {
            if(stopRequested==0)stopRequested=System.nanoTime();
            process.destroy();
        }
        @Override public void fence() { process.destroyForcibly(); }
        public void stop() throws Exception {
            if (process.isAlive()) {
                requestStop();
                long remaining=Math.max(0,TimeUnit.SECONDS.toNanos(15)-(System.nanoTime()-stopRequested));
                if (!process.waitFor(remaining, TimeUnit.NANOSECONDS)) { process.destroyForcibly(); process.waitFor(5,TimeUnit.SECONDS); }
            }
            output.join(1000);
        }
    }
}
