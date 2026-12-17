package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import io.github.rivomesh.*;
import io.github.rivomesh.cdc.JdbcJournal;
import io.github.rivomesh.cdc.TargetProduct;
import java.net.URI;
import java.nio.file.*;
import java.util.*;

/** One controller task uses the single supported pipeline format. */
public final class TaskDefinition {
    private static final ObjectMapper STRICT_YAML = new ObjectMapper(new YAMLFactory())
            .enable(com.fasterxml.jackson.core.JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    static String yamlTaskId(String yaml) throws java.io.IOException {
        return validatedDocument(yaml).path("pipelineId").asText();
    }

    static JsonNode validatedDocument(String yaml) throws java.io.IOException {
        var document = STRICT_YAML.readTree(yaml);
        documentTaskId(document);
        return document;
    }

    private static String documentTaskId(JsonNode document) {
        ConfigurationDocuments.validate(document);
        PipelineConfig.requireCurrentFormat(document);
        String id = document.path("pipelineId").asText();
        if (!id.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")) throw new IllegalArgumentException("TASK_REQUEST_ID_INVALID");
        return id;
    }

    /** Compare previously admitted projections without loading an unavailable connector. */
    static boolean matchesUnavailableConnectorProjection(String trustedYaml, String storedYaml,
                                                         Path tasksDirectory, Path platformData) throws java.io.IOException {
        JsonNode authority = STRICT_YAML.readTree(trustedYaml);
        JsonNode stored = STRICT_YAML.readTree(storedYaml);
        String id = documentTaskId(authority);
        if (!id.equals(documentTaskId(stored))) return false;
        JsonNode journal = authority.path("journal");
        if ("LOCAL".equals(journal.path("mode").asText("LOCAL"))) {
            Path managed = managedJournal(platformData, id);
            if (journal.has("path")) {
                JsonNode path = journal.get("path");
                if (!path.isTextual() || !managed.equals(tasksDirectory.toAbsolutePath().normalize()
                        .resolve(path.textValue()).normalize()))
                    return false;
            }
            if (journal.isMissingNode())
                journal = ((com.fasterxml.jackson.databind.node.ObjectNode) authority).putObject("journal");
            if (!(journal instanceof com.fasterxml.jackson.databind.node.ObjectNode local)) return false;
            local.put("path", managed.toString());
        }
        return authority.equals(stored);
    }

    private static Path managedJournal(Path platformData, String id) {
        return platformData.toAbsolutePath().normalize().resolve("journals").resolve(id);
    }
    final PipelineConfig pipeline;
    final String jobId;
    final Config.Source source;
    final String targetType, targetSchema;
    final String workerYaml;
    private JdbcJournal localKeeper;
    private TaskDefinition(PipelineConfig pipeline,String yaml){
        this.pipeline=pipeline;
        workerYaml=yaml;
        jobId=pipeline.pipelineId;
        source=pipeline.source;
        PipelineConfig.Target first=pipeline.targets.getFirst();
        targetType=pipeline.targets.size()>1?"MULTIPLE":first.productId();
        targetSchema=pipeline.targets.size()>1?pipeline.targets.size()+" targets":String.join(",",first.mappings.values());
    }
    static TaskDefinition parse(String value,Path directory,Path platformData)throws Exception{
        return parse(value,directory,platformData,null);
    }
    static TaskDefinition parse(String value,Path directory,Path platformData,String expectedOwner)throws Exception{
        return parse(value,directory,platformData,expectedOwner,System::getenv);
    }
    static TaskDefinition parse(String value, Path directory, Path platformData, String expectedOwner,
                                java.util.function.Function<String,String> environment) throws Exception {
        ObjectMapper mapper=new ObjectMapper(new YAMLFactory());JsonNode tree=mapper.readTree(value);
        PipelineConfig.requireCurrentFormat(tree);
        PipelineConfig pipeline=PipelineConfig.parse(value,directory,environment);
        ManagedWriterDeclaration declaration=ManagedWriterDeclaration.read(value);
        if(declaration!=null)declaration.requireOwner(expectedOwner);
        if("LOCAL".equals(pipeline.journal.mode)){
            Path managed=managedJournal(platformData,pipeline.pipelineId);
            if(tree.path("journal").has("path")&&!managed.equals(pipeline.localDirectory()))throw new TaskService.Conflict("LOCAL_JOURNAL_MIGRATION_REQUIRED");
            pipeline.journal.path=managed.toString();
            com.fasterxml.jackson.databind.node.ObjectNode object=(com.fasterxml.jackson.databind.node.ObjectNode)tree;
            if(!object.has("journal"))object.set("journal",mapper.createObjectNode());((com.fasterxml.jackson.databind.node.ObjectNode)object.get("journal")).put("path",managed.toString());
        }
        return new TaskDefinition(pipeline,mapper.writeValueAsString(tree));
    }
    void validate(){pipeline.validate();}
    String fingerprint()throws Exception{return pipeline.fingerprint();}
    String stateIdentity(){JdbcJournal.Settings settings=pipeline.journalSettings();return pipeline.journal.mode+"\n"+settings.driver+"\n"+WorkerJdbcTrust.connectionIdentity(settings.url)+"\n"+settings.namespace;}
    String sourceType(){return pipeline.effectiveSourceType();}
    List<Config.Endpoint> endpoints(){return pipeline.source.endpoints();}
    record ServerIdentity(String namespace, Config.Source source) {
        boolean conflictsWith(ServerIdentity other) {
            return other != null && namespace.equals(other.namespace) && source.serverId == other.source.serverId
                    && source.endpoints().stream().anyMatch(left -> other.source.endpoints().stream()
                    .anyMatch(right -> left.host.equalsIgnoreCase(right.host) && left.port == right.port));
        }
    }

    ServerIdentity sharedServerIdentity() {
        var namespace = io.github.rivomesh.cdc.DatabaseSources.serverIdClaimNamespace(sourceType());
        if (namespace != null) return new ServerIdentity(namespace, source);
        var compatibility = pipeline.compatibleCapture();
        if (compatibility == null) return null;
        namespace = io.github.rivomesh.cdc.DatabaseSources.serverIdClaimNamespace(compatibility.providerProduct());
        return namespace == null ? null : new ServerIdentity(namespace, pipeline.compatibleCaptureSource(compatibility));
    }
    String databases(){return String.join(", ",pipeline.databases);}
    /** Explicit allowlist for consumer setup; never return connection URLs or credentials. */
    static String consistency(PipelineConfig.Target destination) {
        return destination.product==TargetProduct.PROVIDED_FILE?"ATOMIC_FILE_PUBLICATION":destination.product.messaging()?"AT_LEAST_ONCE_EVENTS":destination.product.materialized()?"VERSIONED_MATERIALIZATION":"TRANSACTIONAL";
    }
    List<Map<String,Object>> destinations(){return destinations(null);}
    List<Map<String,Object>> destinations(String generation){
        List<Map<String,Object>> result=new ArrayList<>();
        for(PipelineConfig.Target destination:pipeline.targets){
            Map<String,Object> row=new LinkedHashMap<>();row.put("id",destination.id);row.put("product",destination.productId());row.put("mappings",new TreeMap<>(destination.mappings));row.put("consistency",consistency(destination));
            if(!destination.tableRoutes.isEmpty()){
                row.put("tableRoutes",List.copyOf(destination.tableRoutes));
                row.put("explicitTablesOnly",destination.explicitTablesOnly);
            }
            row.put("transactionSkipAvailable",io.github.rivomesh.cdc.TransactionSkipRecovery.supports(destination));
            if (destination.product.messaging()) {
                io.github.rivomesh.cdc.BrokerMessageBindings.describeRetainedReceipt(destination, row);
                io.github.rivomesh.cdc.BrokerMessageBindings.describeResource(destination, pipeline.pipelineId, generation, row);
            }
            PublicationHistoryEnrollments.describeRecovery(pipeline,destination,row);
            result.add(row);
        }return result;
    }
    synchronized void holdLocalJournal()throws Exception{
        if("LOCAL".equals(pipeline.journal.mode)&&!pipeline.journal.replicateLocalJournal&&localKeeper==null){pipeline.prepareLocalDirectory();localKeeper=new JdbcJournal(pipeline.journalSettings());}
    }
    synchronized void holdExistingLocalJournal()throws Exception{
        if("LOCAL".equals(pipeline.journal.mode)&&!pipeline.journal.automaticFailover&&localKeeper==null&&Files.isRegularFile(pipeline.localDirectory().resolve("rivomesh.mv.db")))localKeeper=new JdbcJournal(pipeline.existingJournalSettings());
    }
    synchronized void closeLocalJournal()throws Exception{if(localKeeper!=null)try{localKeeper.close();}finally{localKeeper=null;}}
    synchronized void transferLocalJournalTo(TaskDefinition replacement){
        // Only called for a new, unpublished definition of the same verified local journal.
        replacement.localKeeper=localKeeper;
        localKeeper=null;
    }
    private static String destination(String url) {
        try {
            URI uri = URI.create(url.startsWith("jdbc:") ? url.substring("jdbc:".length()) : url);
            if (uri.getHost() != null) {
                String scheme = uri.getScheme();
                int port = uri.getPort() < 0 ? defaultDestinationPort(url, scheme) : uri.getPort();
                String path = uri.getPath();
                if (("http".equals(scheme) || "https".equals(scheme)) && "/".equals(path)) path = "";
                return scheme + "://" + uri.getHost().toLowerCase(Locale.ROOT) + ":" + port + path;
            }
        } catch (RuntimeException ignored) {
            // Use the original address if its authority cannot be normalized.
        }
        return url.split("\\?", 2)[0];
    }

    private static int defaultDestinationPort(String url, String scheme) {
        String jdbcUrl = url.startsWith("jdbc:") ? url : "jdbc:" + url;
        Integer declared = io.github.rivomesh.cdc.JdbcTargets.legacyDefaultPort(jdbcUrl);
        if (declared != null) return declared;
        Integer defaultPort = io.github.rivomesh.cdc.JdbcUrlProtocols.defaultPort(jdbcUrl);
        if (defaultPort != null) return defaultPort;
        Integer analyticalPort = io.github.rivomesh.cdc.AnalyticalConnectionV1.defaultPort(jdbcUrl);
        if (analyticalPort != null) return analyticalPort;
        return switch (scheme) {
            case "http" -> 80;
            case "https" -> 443;
            default -> io.github.rivomesh.cdc.BrokerMessageBindings.defaultTargetPort(scheme, 4222);
        };
    }

    private static String destination(PipelineConfig.Target target) {
        String product = target.productId();
        String endpoint = WorkerJdbcTrust.nativeEndpoint(product, target.url);
        if (target.providedJdbc()) return target.jdbcPolicy().entry().provider().destinationKey(endpoint);
        String key = null;
        if (io.github.rivomesh.cdc.StatefulTargets.supports(product))
            key = io.github.rivomesh.cdc.StatefulTargets.require(product).destinationAddressKey(target.url);
        else if (io.github.rivomesh.cdc.MessageConnectorV1.destination(product) != null
                || io.github.rivomesh.cdc.BrokerMessageBindings.canonicalTargetAddress(product))
            key = io.github.rivomesh.cdc.MessageConnectors.require(product).provider().destinationAddressKey(target.url);
        return key == null ? destination(endpoint) : key;
    }

    Map<String,Set<String>> spaces(boolean metadata){
        Map<String,Set<String>> result=new HashMap<>();
        for(PipelineConfig.Target t:pipeline.targets){
            Set<String> names=result.computeIfAbsent(destination(t), key->new HashSet<>());
            if(t.physicalMessageTarget()){
                Set<String> topics=new HashSet<>();
                topics.add(io.github.rivomesh.cdc.BrokerMessageBindings.topicClaim(t.productId(),t.messaging.topic));
                if(t.messaging.recoveryNotice!=null)topics.add(io.github.rivomesh.cdc.BrokerMessageBindings.topicClaim(t.productId(),t.messaging.recoveryNotice.controlTopic));
                names.addAll(topics);
                for(String endpoint:t.messaging.endpoints)result.computeIfAbsent(destination(endpoint),key->new HashSet<>()).addAll(topics);
            } else {
                String claim = io.github.rivomesh.cdc.BrokerMessageBindings.namespaceClaim(t, pipeline.pipelineId);
                if (claim == null) names.addAll(t.routing().namespaces());
                else names.add(claim);
            }
            if(metadata&&!t.product.messaging()&&t.product!=TargetProduct.PROVIDED_FILE)names.add(t.metadataSchema);
        }
        return result;
    }
    Map<String,Set<String>> metadataSpaces(){
        Map<String,Set<String>> result=new HashMap<>();
        for (PipelineConfig.Target target : pipeline.targets)
            if (!target.product.messaging() && target.product != TargetProduct.PROVIDED_FILE)
                result.computeIfAbsent(destination(target), key -> new HashSet<>()).add(target.metadataSchema);
        return result;
    }
    boolean overlaps(TaskDefinition other){Map<String,Set<String>> mine=spaces(false),all=spaces(true),theirs=other.spaces(false),theirAll=other.spaces(true);return intersects(mine,theirAll)||intersects(theirs,all);}
    private static boolean intersects(Map<String,Set<String>> a,Map<String,Set<String>> b){for(String destination:a.keySet())if(b.containsKey(destination))for(String name:a.get(destination))if(b.get(destination).contains(name))return true;return false;}
}
