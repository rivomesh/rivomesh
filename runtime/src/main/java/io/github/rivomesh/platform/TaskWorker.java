package io.github.rivomesh.platform;

import io.github.rivomesh.cdc.LocalJournalCheckpointRecovery;
import io.github.rivomesh.cdc.SnapshotFiles;
import io.github.rivomesh.FailureDiagnostics;
import io.github.rivomesh.api.SourceCaptureRecoveryProvider.WorkerPermit;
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
    record LaunchGrant(String variable, String encoded, String projectionSha256,
                       String requiredCode, String projectionChangedCode) {
        @Override public String toString() { return variable + "=[redacted]"; }

        void install(byte[] projection, Map<String,String> environment) {
            if (!io.github.rivomesh.cdc.Codec.sha256(projection).equals(projectionSha256))
                throw new IllegalStateException(projectionChangedCode);
            environment.put(variable, encoded);
        }
    }

    record LaunchOptions(LaunchGrant grant, WorkerPermit capturePermit, boolean restarting,
                         WorkerJdbcTrust.Manifest trust) {
        LaunchOptions(LaunchGrant grant, WorkerPermit capturePermit, boolean restarting) {
            this(grant, capturePermit, restarting, null);
        }
    }

    interface Factory {
        TaskWorker start(Path config, Path log, int heapMiB) throws Exception;
        default TaskWorker start(Path config, Path log, int heapMiB, LaunchOptions options) throws Exception {
            if (options.capturePermit() != null)
                throw new IllegalStateException(options.capturePermit().unsupportedCode());
            if (options.grant() != null) throw new IllegalStateException(options.grant().requiredCode());
            if (options.trust() != null) throw new IllegalStateException("CONNECTION_MANAGED_CA_PATH_UNSUPPORTED");
            return start(config, log, heapMiB);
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
        private boolean captureRecoveryPending;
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
            this(config,log,heapMiB,protectedNames,grants,parent,main,new LaunchOptions(null,null,false),null,false);
        }
        Jvm(Path config,Path log,int heapMiB,Set<String> protectedNames,Map<String,String> parent,String main,
            LaunchOptions options)throws Exception{
            this(config,log,heapMiB,protectedNames,null,parent,main,options,null,false);
        }
        static Factory factory(PlatformConfig deployment){
            return new Factory(){
                @Override public TaskWorker start(Path config,Path log,int heapMiB)throws Exception{
                    return start(config,log,heapMiB,new LaunchOptions(null,null,false));
                }
                @Override public TaskWorker start(Path config,Path log,int heapMiB,LaunchOptions options)throws Exception{
                    return new Jvm(config,log,heapMiB,deployment.protectedEnvironment,deployment.workerSecretReferences,
                            deployment.workerEnvironment(),"io.github.rivomesh.Main",options,deployment.dataReplicaWorker,
                            deployment.cluster!=null&&deployment.cluster.ratis!=null);
                }
            };
        }
        static Path javaExecutable(){return Paths.get(System.getProperty("java.home"),"bin","java");}
        private Jvm(Path config,Path log,int heapMiB,Set<String> protectedNames,Map<String,List<String>> grants,
                    Map<String,String> parent,String main,LaunchOptions options,
                    RatisDataArchiveCommand.WorkerProfile replica,boolean requireController)throws Exception{
            captureRecoveryPending=options.restarting();
            String cp = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
            byte[] projection=PrivateFiles.read(config,1024*1024);
            String definition=new String(projection,StandardCharsets.UTF_8);
            Map<String,String> environment=environment(parent,definition,protectedNames,grants);
            var command = new ArrayList<>(List.of(javaExecutable().toString(), "-Xmx" + heapMiB + "m",
                    "-XX:ActiveProcessorCount=" + Runtime.getRuntime().availableProcessors()));
            command.add("-D" + JvmTelemetry.WORKER_SAMPLING + "=true");
            if(requireController)command.add("-D"+ManagedWorkerLifetime.CONTROLLER_PIPE+"=true");
            var capturePermit = options.capturePermit();
            if (capturePermit != null) {
                if (!capturePermit.task().equals(TaskDefinition.yamlTaskId(definition)))
                    throw new IllegalStateException(capturePermit.scopeChangedCode());
                command.add("-D" + capturePermit.property() + "=" + capturePermit.task());
            }
            var trust = options.trust();
            Path trustFile = trust == null ? null : config.toAbsolutePath()
                    .resolveSibling(".worker-ca-" + processEpoch + ".json");
            if (trustFile != null) {
                if (!io.github.rivomesh.cdc.Codec.sha256(projection).equals(trust.projection()))
                    throw new IllegalStateException("WORKER_CA_PROJECTION_CHANGED");
                command.add("-D" + WorkerJdbcTrust.PROPERTY + "=" + trustFile);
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
            if (options.grant() != null) options.grant().install(projection, environment);
            builder.environment().clear();
            builder.environment().putAll(environment);
            try {
                if (trustFile != null) PrivateFiles.write(trustFile, io.github.rivomesh.Model.JSON.writeValueAsBytes(trust));
                process = builder.start();
            } catch (IOException | RuntimeException failure) {
                if (trustFile != null) {
                    try { PrivateFiles.delete(trustFile); }
                    catch (IOException cleanup) { failure.addSuppressed(cleanup); }
                }
                throw failure;
            }
            if (trustFile != null) process.onExit().thenRun(() -> {
                try { PrivateFiles.delete(trustFile); }
                catch (IOException cleanup) { trustFile.toFile().deleteOnExit(); }
                for (String reference : trust.certificates().keySet()) {
                    Path pem = WorkerJdbcTrust.brokerPath(trustFile, reference);
                    try { PrivateFiles.delete(pem); }
                    catch (IOException cleanup) { pem.toFile().deleteOnExit(); }
                }
            });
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
            }else if(WorkerProductDiagnostics.observe(message, log)){
                return;
            }else if(message.startsWith(JvmTelemetry.SAMPLE_PREFIX)){
                var sample = JvmTelemetry.read(message, Instant.now(), processEpoch);
                if (sample != null) jvmSample = sample;
            }else if(LocalJournalCheckpointRecovery.RECOVERED.equals(message))
                record(log,WorkerDiagnostics.Event.JOURNAL_CHECKPOINT_RECOVERED,null);
            else if("JOURNAL_BACKPRESSURE".equals(message))record(log,WorkerDiagnostics.Event.BACKPRESSURE,null);
            else if("JOURNAL_BACKPRESSURE_CLEARED".equals(message))record(log,WorkerDiagnostics.Event.BACKPRESSURE_CLEARED,null);
            else if(message.startsWith("PIPELINE_RETRY ")){
                // A lease retry can precede a successful open without producing a capture failure marker.
                try { captureRecoveryPending |= WorkerDiagnostics.observeRetry(log,message); }
                catch (IOException unavailable) { /* The Worker can retry without a diagnostic record. */ }
            }
            else if(message.startsWith("TARGET_")){
                try{WorkerDiagnostics.observeTarget(log,message);}
                catch(IOException unavailable){/* Target diagnostics are best effort, like capture diagnostics. */}
            }else if (message.startsWith("PIPELINE_STAGE ")) {
                try { WorkerDiagnostics.observeSnapshot(log,message); }
                catch (IOException unavailable) { /* Snapshot diagnostics are best effort. */ }
            }else if(message.startsWith(DIAGNOSTIC_PREFIX)){
                String value=message.substring(DIAGNOSTIC_PREFIX.length());
                if("CLEAR".equals(value)){
                    boolean recovered=diagnostic!=null||captureRecoveryPending;
                    diagnostic=null;
                    captureRecoveryPending=false;
                    if (readyAt == null) readyAt = Instant.now();
                    record(log,recovered ? WorkerDiagnostics.Event.CAPTURE_RECOVERED : WorkerDiagnostics.Event.CAPTURE_READY,null);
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
            for (var entry : io.github.rivomesh.SourceCaptureRecovery.primaryRouteEnvironments().entrySet()) {
                String routeKey = entry.getValue();
                if (protectedNames.contains(routeKey) || !parent.containsKey(routeKey) || parent.get(routeKey).isBlank()) continue;
                var document = WorkerSecretReferences.taskDocument(yaml);
                if (!entry.getKey().equals(document.path("source").path("type").asText())) continue;
                String prefix = document.path("pipelineId").asText()+"|";
                String routes = Arrays.stream(parent.get(routeKey).split(";")).filter(r -> r.startsWith(prefix))
                        .collect(java.util.stream.Collectors.joining(";"));
                if (!routes.isEmpty()) result.put(routeKey, routes);
            }
            for (var entry : io.github.rivomesh.SourceCaptureRecovery.decoderEnvironments().entrySet()) {
                String key = entry.getValue();
                if (!parent.containsKey(key) || protectedNames.contains(key)) continue;
                var source = WorkerSecretReferences.taskDocument(yaml).path("source");
                if (!entry.getKey().equals(source.path("type").asText())) continue;
                if (!parent.get(key).matches("[2-9]|1[0-9]|20")) throw new IllegalArgumentException("CDC_DECODER_COUNT_INVALID");
                result.put(key,parent.get(key));
            }
            for (var profile : io.github.rivomesh.cdc.AnalyticalTargetV1.profiles()) {
                String directory = profile.baselineEnvironment();
                if (directory == null || !parent.containsKey(directory) || protectedNames.contains(directory)) continue;
                for (var target : WorkerSecretReferences.taskDocument(yaml).path("targets")) {
                    if (profile.product().equals(target.path("product").asText())
                            && "INCREMENTAL_ONLY".equals(target.path("syncMode").asText())
                            && target.path(profile.group()).hasNonNull(profile.baselineField())) {
                        result.put(directory, parent.get(directory));
                        break;
                    }
                }
            }
            if (SnapshotFiles.entries().stream().anyMatch(entry -> parent.containsKey(entry.profile().environment()))) {
                var task = WorkerSecretReferences.taskDocument(yaml);
                forwardMountRoot(SnapshotFiles.find(task.path("source").path("type").asText()), parent, protectedNames, result);
                for (var target : task.path("targets"))
                    forwardMountRoot(SnapshotFiles.find(target.path("product").asText()), parent, protectedNames, result);
            }
            for (var entry : io.github.rivomesh.cdc.BrokerMessageBindings.workerEnvironmentProfiles().entrySet()) {
                String product = entry.getKey();
                var profile = entry.getValue();
                String variable = profile.variable();
                if (!parent.containsKey(variable) || protectedNames.contains(variable)) continue;
                var task = WorkerSecretReferences.taskDocument(yaml);
                var source = task.path("source");
                boolean required = product.equals(source.path("type").asText())
                        && source.path(profile.sourceGroup()).path(profile.sourceFlag()).asBoolean();
                for (var target : task.path("targets")) {
                    required |= product.equals(target.path("product").asText())
                            && target.path("url").asText().startsWith(profile.targetEndpointPrefix());
                }
                if (required) result.put(variable, parent.get(variable));
            }
            for(String key:WorkerSecretReferences.permitted(yaml,grants)){
                if(WorkerSecretReferences.protectedName(key,protectedNames))throw new IllegalArgumentException("WORKER_ENVIRONMENT_DENIED");
                if(parent.containsKey(key))result.put(key,parent.get(key));
                else if(grants!=null)throw new IllegalArgumentException("WORKER_SECRET_REFERENCE_UNSET");
            }return result;
        }
        public boolean alive() { return process.isAlive(); }
        public int exitCode() {
            int code = process.exitValue();
            // Read the last failure marker before the supervisor records the exit and starts another worker.
            try { output.join(1000); }
            catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); }
            return code;
        }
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
