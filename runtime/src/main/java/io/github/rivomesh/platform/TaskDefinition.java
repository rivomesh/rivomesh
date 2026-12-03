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
        return documentTaskId(STRICT_YAML.readTree(yaml));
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
    String stateIdentity(){JdbcJournal.Settings settings=pipeline.journalSettings();return pipeline.journal.mode+"\n"+settings.driver+"\n"+settings.url+"\n"+settings.namespace;}
    String sourceType(){return pipeline.effectiveSourceType();}
    List<Config.Endpoint> endpoints(){return pipeline.source.endpoints();}
    Config.Source mysqlCapture() {
        if ("MYSQL".equals(sourceType())) return source;
        return pipeline.perconaCaptures() ? pipeline.perconaCaptureSource() : null;
    }
    String databases(){return String.join(", ",pipeline.databases);}
    /** Explicit allowlist for consumer setup; never return connection URLs or credentials. */
    List<Map<String,Object>> destinations(){return destinations(null);}
    List<Map<String,Object>> destinations(String generation){
        List<Map<String,Object>> result=new ArrayList<>();
        for(PipelineConfig.Target destination:pipeline.targets){
            Map<String,Object> row=new LinkedHashMap<>();row.put("id",destination.id);row.put("product",destination.productId());row.put("mappings",new TreeMap<>(destination.mappings));row.put("consistency",destination.product==TargetProduct.PROVIDED_FILE?"ATOMIC_FILE_PUBLICATION":destination.product.messaging()?"AT_LEAST_ONCE_EVENTS":destination.product.materialized()?"VERSIONED_MATERIALIZATION":"TRANSACTIONAL");
            if(!destination.tableRoutes.isEmpty()){
                row.put("tableRoutes",List.copyOf(destination.tableRoutes));
                row.put("explicitTablesOnly",destination.explicitTablesOnly);
            }
            row.put("transactionSkipAvailable",io.github.rivomesh.cdc.TransactionSkipRecovery.supports(destination));
            if(destination.product==TargetProduct.RABBITMQ&&destination.messaging.rabbitReceiptStream)
                row.put("rabbitReceiptReviewAvailable",true);
            if(destination.product==TargetProduct.IBM_MQ)row.put("resource",destination.messaging.stream);
            if(destination.product==TargetProduct.KAFKA||destination.product==TargetProduct.EMQX)row.put("resource",destination.messaging.topic);
            if(destination.product==TargetProduct.PULSAR){
                String topic=destination.messaging.topic;
                if(destination.messaging.pulsarDedicatedTopic){
                    row.put("dedicatedTopic",true);
                    row.put("topicNamespace",topic.substring(0,topic.lastIndexOf('/')));
                    if(generation!=null)row.put("resource",io.github.rivomesh.transport.pulsar.PulsarTransport.dedicatedTopic(
                            topic,io.github.rivomesh.cdc.MessagePublishers.binding(pipeline.pipelineId,destination.id,generation)));
                }else row.put("resource",topic);
            }
            if(destination.product==TargetProduct.KAFKA&&destination.messaging.recoveryNotice!=null){
                row.put("kafkaNoticePlanningAvailable",true);
                if(pipeline.kafkaHistoryFromFirstSend&&destination.messaging.physicalTopic!=null
                        &&destination.messaging.retainPublicationAttempts)row.put("kafkaSkipAvailable",true);
            }
            if(destination.product==TargetProduct.REDIS_STREAMS||destination.product==TargetProduct.NATS_JETSTREAM)row.put("resource",destination.messaging.stream);
            if(destination.product==TargetProduct.ROCKETMQ){row.put("topicPrefix",destination.messaging.topic);if(generation!=null)row.put("resource",io.github.rivomesh.transport.rocketmq.RocketTransport.physicalTopic(destination.messaging.topic,io.github.rivomesh.cdc.MessagePublishers.binding(pipeline.pipelineId,destination.id,generation)));}
            if(destination.product==TargetProduct.ACTIVEMQ_ARTEMIS){row.put("queuePrefix",destination.messaging.stream);if(generation!=null)row.put("resource",io.github.rivomesh.transport.artemis.ArtemisTransport.physicalQueue(destination.messaging.stream,io.github.rivomesh.cdc.MessagePublishers.binding(pipeline.pipelineId,destination.id,generation)));}
            if(destination.product==TargetProduct.ACTIVEMQ_CLASSIC){row.put("queuePrefix",destination.messaging.stream);if(generation!=null)row.put("resource",io.github.rivomesh.transport.classic.ClassicTransport.physicalQueue(destination.messaging.stream,io.github.rivomesh.cdc.MessagePublishers.binding(pipeline.pipelineId,destination.id,generation)));}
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
    private static String destination(String url){
        if (url.startsWith("ibmmq:") || url.startsWith("ibmmqs:"))
            return io.github.rivomesh.transport.ibmmq.IbmMqAddress.parse(url).queueScope();
        try{URI uri=URI.create(url.startsWith("jdbc:")?url.substring("jdbc:".length()):url);if(uri.getHost()!=null&&(uri.getScheme().equals("redis")||uri.getScheme().equals("rediss"))){String path=uri.getPath();return uri.getScheme()+"://"+uri.getHost().toLowerCase(Locale.ROOT)+":"+(uri.getPort()<0?6379:uri.getPort())+"/"+(path==null||path.isEmpty()?0:Integer.parseInt(path.substring(1)));}if(uri.getHost()!=null)return uri.getScheme()+"://"+uri.getHost().toLowerCase(Locale.ROOT)+":"+(uri.getPort()<0?(uri.getScheme().equals("http")?80:uri.getScheme().equals("https")?443:uri.getScheme().equals("mysql")?3306:uri.getScheme().equals("gbase")?5258:uri.getScheme().equals("postgresql")?5432:uri.getScheme().equals("amqp")?5672:uri.getScheme().equals("amqps")?5671:uri.getScheme().equals("kafka")?9092:uri.getScheme().equals("pulsar")?6650:uri.getScheme().equals("pulsar+ssl")?6651:uri.getScheme().equals("rocketmq")?9876:uri.getScheme().equals("activemq")?61616:uri.getScheme().equals("activemqs")?61617:uri.getScheme().equals("artemis")||uri.getScheme().equals("artemiss")?61616:4222):uri.getPort())+((uri.getScheme().equals("http")||uri.getScheme().equals("https"))&&("/".equals(uri.getPath())||uri.getPath().isEmpty())?"":uri.getPath());}
        catch(RuntimeException ignored){/* exact conservative URL comparison */}return url.split("\\?",2)[0];
    }
    Map<String,Set<String>> spaces(boolean metadata){
        Map<String,Set<String>> result=new HashMap<>();
        for(PipelineConfig.Target t:pipeline.targets){
            Set<String> names=result.computeIfAbsent(t.providedJdbc()
                    ? t.jdbcPolicy().entry().provider().destinationKey(t.url) : destination(t.url),
                    key->new HashSet<>());
            if(t.product==TargetProduct.KAFKA){
                Set<String> topics=new HashSet<>();
                topics.add("kafka-topic:"+t.messaging.topic);
                if(t.messaging.recoveryNotice!=null)topics.add("kafka-topic:"+t.messaging.recoveryNotice.controlTopic);
                names.addAll(topics);
                for(String endpoint:t.messaging.endpoints)result.computeIfAbsent(destination(endpoint),key->new HashSet<>()).addAll(topics);
            }else if(t.product==TargetProduct.IBM_MQ)names.add("ibmmq-queue:"+t.messaging.stream);
            else if(t.product==TargetProduct.REDIS_STREAMS)names.add("redis-stream:"+t.messaging.stream);
            else if(t.product==TargetProduct.PULSAR)names.add(t.messaging.pulsarDedicatedTopic
                    ?"pulsar-dedicated-publication:"+pipeline.pipelineId+":"+t.id:"pulsar-topic:"+t.messaging.topic);
            else if(t.product==TargetProduct.ROCKETMQ)names.add("rocketmq-publication:"+pipeline.pipelineId+":"+t.id);
            else if(t.product==TargetProduct.ACTIVEMQ_CLASSIC)names.add("classic-publication:"+pipeline.pipelineId+":"+t.id);
            else if(t.product==TargetProduct.ACTIVEMQ_ARTEMIS)names.add("artemis-publication:"+pipeline.pipelineId+":"+t.id);
            else names.addAll(t.routing().namespaces());
            if(metadata&&!t.product.messaging()&&t.product!=TargetProduct.PROVIDED_FILE)names.add(t.metadataSchema);
        }
        return result;
    }
    Map<String,Set<String>> metadataSpaces(){
        Map<String,Set<String>> result=new HashMap<>();
        for (PipelineConfig.Target target : pipeline.targets)
            if (!target.product.messaging() && target.product != TargetProduct.PROVIDED_FILE)
                result.computeIfAbsent(destination(target.url), key -> new HashSet<>()).add(target.metadataSchema);
        return result;
    }
    boolean overlaps(TaskDefinition other){Map<String,Set<String>> mine=spaces(false),all=spaces(true),theirs=other.spaces(false),theirAll=other.spaces(true);return intersects(mine,theirAll)||intersects(theirs,all);}
    private static boolean intersects(Map<String,Set<String>> a,Map<String,Set<String>> b){for(String destination:a.keySet())if(b.containsKey(destination))for(String name:a.get(destination))if(b.get(destination).contains(name))return true;return false;}
}
