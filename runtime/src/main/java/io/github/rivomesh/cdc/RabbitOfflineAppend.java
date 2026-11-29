package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import com.rabbitmq.client.Connection;
import io.github.rivomesh.PipelineConfig;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/** The broker-host operator preserves the native write exclusion throughout the PostgreSQL operation. */
public final class RabbitOfflineAppend implements AutoCloseable {
    static final String NONCE_ARGUMENT="x-rivomesh-offline-nonce";
    private static final String TOOLS_ENV="RIVOMESH_RABBIT_OFFLINE_BROKER_TOOLS";
    private static final String AUDIT_USER_ENV="RIVOMESH_RABBIT_REVIEW_USERNAME";
    private static final String AUDIT_PASSWORD_ENV="RIVOMESH_RABBIT_REVIEW_PASSWORD";
    private static final long NATIVE_BUDGET_NANOS=TimeUnit.SECONDS.toNanos(24);
    private static final Set<String> REVIEWED_LISTENERS=Set.of("amqp","amqp/ssl","stream","stream/ssl","http","https","clustering");
    private final Path control,streams;
    private final String vhost,writerName,nonce,challenge;
    private final RabbitOfflineOriginReview.Origin origin;
    private final PipelineConfig.Target target;
    private final Connection writer;
    private final RabbitOfflineOriginReview.Audit audit;
    private final long deadline;
    private Set<String> brokerNodes;

    public record OwnerAuthority(Path brokerTools,String directoryBinding) {}

    public static boolean controllerVariable(String variable){
        return Set.of(TOOLS_ENV,AUDIT_USER_ENV,AUDIT_PASSWORD_ENV,"RABBITMQ_ERLANG_COOKIE","ERL_COOKIE").contains(variable);
    }

    /** Only a controller's trusted service environment can supply the native executable directory. */
    public static OwnerAuthority ownerAuthority(PipelineConfig.Target target,String node,String directory){
        if(target.messaging.rabbitOfflineOwnerNode==null||!target.messaging.rabbitOfflineOwnerNode.equals(node)
                ||directory==null||directory.isBlank())throw refused("RABBIT_OFFLINE_RATIS_WRONG_OWNER");
        String configured=System.getenv(TOOLS_ENV);
        if(configured==null||configured.isBlank())throw refused("RABBIT_OFFLINE_RATIS_TOOLS_REQUIRED");
        Path tools=Path.of(configured);
        if(!tools.isAbsolute()||!tools.equals(tools.normalize()))throw refused("RABBIT_OFFLINE_RATIS_TOOLS_REQUIRED");
        return new OwnerAuthority(tools,Codec.sha256(node+"\n"+directory));
    }

    public static String reservedVhost(String endpoint){
        try{
            // Match the AMQP client's vhost decoding, including percent-encoded aliases.
            var uri=URI.create(endpoint);
            String path=uri.getPath();
            return path!=null&&path.matches("/rivo\\.offline\\.[a-f0-9]{32}")?path.substring(1):null;
        }catch(IllegalArgumentException invalid){return null;}
    }

    public static String ratisVhostClaim(PipelineConfig.Target target){
        String vhost=reservedVhost(target.url);
        boolean prepared=target.messaging.rabbitOfflineOrigin!=null;
        if(target.messaging.endpoints.stream().anyMatch(endpoint->reservedVhost(endpoint)!=null)
                ||(vhost!=null)!=prepared||prepared&&target.messaging.rabbitOfflineOwnerNode==null)
            throw new IllegalArgumentException("RABBIT_OFFLINE_RATIS_VHOST_RESERVED");
        return vhost==null?null:"rabbit-offline-vhost\n"+vhost;
    }

    private RabbitOfflineAppend(Path controls,PipelineConfig config,PipelineConfig.Target target,String generation,
                                long callerDeadline)throws Exception{
        if(!controls.isAbsolute()||!controls.equals(controls.normalize()))
            throw refused("RABBIT_OFFLINE_BROKER_TOOLS_REQUIRED");
        control=tool(controls,"rabbitmqctl");
        streams=tool(controls,"rabbitmq-streams");
        writerName=target.username;
        this.target=target;
        nonce=target.messaging.rabbitOfflineOrigin;
        origin=RabbitOfflineOriginReview.expected(config.pipelineId,target.id,generation,nonce);
        vhost=origin.virtualHost();
        var random=new byte[24];
        new java.security.SecureRandom().nextBytes(random);
        challenge=HexFormat.of().formatHex(random);
        String auditor=System.getenv(AUDIT_USER_ENV);
        String password=System.getenv(AUDIT_PASSWORD_ENV);
        var factory=RabbitOfflineOriginReview.connectionFactory(target,origin,auditor,password);
        if(!literalLoopback(target.url)||!literalLoopback(target.messaging.adminUrl)||!writerName.matches("[A-Za-z0-9._-]{1,128}"))
            throw refused("RABBIT_OFFLINE_BROKER_HOST_REQUIRED");
        deadline=Math.min(callerDeadline,System.nanoTime()+NATIVE_BUDGET_NANOS);
        remainingMillis();
        audit=new RabbitOfflineOriginReview.Audit(URI.create(target.messaging.adminUrl),auditor,password,deadline);
        try{writer=factory.newConnection(challenge);}
        catch(Exception unavailable){audit.close();throw unavailable;}
        if(!"4.3.8".equals(String.valueOf(writer.getServerProperties().get("version")))){
            close();
            throw refused("RABBIT_OFFLINE_BROKER_VERSION_UNSUPPORTED");
        }
    }

    static RabbitOfflineAppend open(Path tools,PipelineConfig config,PipelineConfig.Target target,
                                    String generation,List<TableSchema> tables)throws Exception{
        return open(tools,config,target,generation,tables,Long.MAX_VALUE);
    }

    static RabbitOfflineAppend open(Path tools,PipelineConfig config,PipelineConfig.Target target,
                                    String generation,List<TableSchema> tables,long callerDeadline)throws Exception{
        var opened=new RabbitOfflineAppend(tools,config,target,generation,callerDeadline);
        try{
            opened.requireScope(target,tables);
            return opened;
        }catch(Exception failure){
            opened.close();
            throw failure;
        }
    }

    public static boolean literalLoopback(String url){
        try{return Set.of("127.0.0.1","[::1]","::1").contains(URI.create(url).getHost());}
        catch(RuntimeException invalid){return false;}
    }

    private void requireScope(PipelineConfig.Target target,List<TableSchema> tables)throws Exception{
        brokerNodes=managementNodes();
        if(brokerNodes.size()==1){
            RabbitOfflineOriginReview.requireAcl(audit,target,origin);
            requireInternalAuth(null);
        }else{
            RabbitOfflineOriginReview.requirePermissions(audit,target,origin,true);
        }
        RabbitOfflineOriginReview.requireOriginMetadata(audit,origin,nonce,brokerNodes.size());
        // Drain any connection with a cached grant before observing the business queues or the stream marker.
        if(brokerNodes.size()==3)verifyStillExclusive();
        RabbitOfflineOriginReview.verifyMarker(writer,audit,origin,Math.min(deadline,System.nanoTime()+TimeUnit.SECONDS.toNanos(5)));

        var queues=new TreeSet<String>();
        for(var table:tables){
            if(!target.includes(table))continue;
            String namespace=target.mappings.get(table.database);
            queues.add(namespace+".__schema");
            queues.add(namespace+".__transactions");
            queues.add(MessageSink.channel(namespace,table));
        }
        if(queues.isEmpty()||queues.size()>128)throw refused("RABBIT_OFFLINE_PREPARED_QUEUE_SCOPE_INVALID");
        var all=audit.get("/api/queues/"+vhost+"?disable_stats=true&page=1&page_size=130");
        var rows=all.isArray()?all:all.path("items");
        var actual=new TreeSet<String>();
        if(!rows.isArray()||!all.isArray()&&all.path("total_count").asInt(-1)!=rows.size())
            throw refused("RABBIT_OFFLINE_PREPARED_QUEUE_SCOPE_INVALID");
        for(var row:rows)actual.add(row.path("name").asText());
        var expected=new TreeSet<>(queues);
        expected.add(origin.stream());
        if(!expected.equals(actual))throw refused("RABBIT_OFFLINE_PREPARED_QUEUE_SCOPE_INVALID");
        try(var channel=writer.createChannel()){
            for(String queue:queues){
                requireBusinessMetadata(audit.get("/api/queues/"+vhost+"/"+queue+"?disable_stats=true"),queue,nonce);
                var state=channel.queueDeclarePassive(queue);
                if(state.getMessageCount()!=0||state.getConsumerCount()!=0)
                    throw refused("RABBIT_OFFLINE_PREEXISTING_BUSINESS_HISTORY");
            }
        }
        if(brokerNodes.size()==1)verifyStillExclusive();
    }

    void verifyStillExclusive()throws Exception{
        if(!writer.isOpen())throw refused("RABBIT_OFFLINE_WRITER_CONNECTION_LOST");
        if(!brokerNodes.equals(managementNodes()))throw refused("RABBIT_OFFLINE_BROKER_AUTHORITY_UNVERIFIED");
        Map<String,List<String>> closedGrants=RabbitOfflineOriginReview.requirePermissions(audit,target,origin,brokerNodes.size()==3);
        var userLimits=audit.get("/api/user-limits/"+writerName);
        if(!userLimits.isArray()||userLimits.size()!=1||!writerName.equals(userLimits.get(0).path("user").asText())
                ||userLimits.get(0).path("value").path("max-connections").asInt(-1)!=1)
            throw refused("RABBIT_OFFLINE_EXCLUSIVE_WRITER_REQUIRED");
        if(brokerNodes.size()==3){
            verifyFrozenBrokers(closedGrants);
            if(!writer.isOpen())throw refused("RABBIT_OFFLINE_WRITER_CONNECTION_LOST");
            return;
        }
        var sessions=json(control,"list_connections","user","vhost","client_properties","--formatter","json");
        var streamSessions=json(streams,"list_stream_connections","user","vhost","--formatter","json");
        int live=0;
        for(var session:sessions){
            if(!vhost.equals(session.path("vhost").asText()))continue;
            if(!writerName.equals(session.path("user").asText())||!session.path("client_properties").toString().contains(challenge))
                throw refused("RABBIT_OFFLINE_WRITER_DRAIN_UNVERIFIED");
            live++;
        }
        for(var session:streamSessions)if(vhost.equals(session.path("vhost").asText()))
            throw refused("RABBIT_OFFLINE_WRITER_DRAIN_UNVERIFIED");
        if(live!=1)throw refused("RABBIT_OFFLINE_WRITER_DRAIN_UNVERIFIED");
        var nativeHead=json(streams,"stream_status","--vhost",vhost,"--formatter","json",origin.stream());
        if(nativeHead.size()!=1||!"writer".equals(nativeHead.get(0).path("role").asText())
                ||nativeHead.get(0).path("first_offset").asLong(-1)!=0
                ||nativeHead.get(0).path("offset").asLong(-1)!=0
                ||nativeHead.get(0).path("committed_offset").asLong(-1)!=0)
            throw refused("RABBIT_OFFLINE_ORIGIN_HEAD_CHANGED");
    }

    private Set<String> managementNodes()throws Exception{
        var nodes=audit.get("/api/nodes");
        var names=new TreeSet<String>();
        if(!nodes.isArray()||nodes.size()!=1&&nodes.size()!=3)
            throw refused("RABBIT_OFFLINE_BROKER_AUTHORITY_UNVERIFIED");
        for(var node:nodes){
            String name=node.path("name").asText();
            if(!node.path("running").asBoolean()||name.isBlank()||!names.add(name)
                    ||nodes.size()==3&&(!name.matches("[A-Za-z0-9_-]{1,64}@[A-Za-z0-9_.-]{1,190}")
                    ||node.path("being_drained").asBoolean(true)))
                throw refused("RABBIT_OFFLINE_BROKER_AUTHORITY_UNVERIFIED");
        }
        return names;
    }

    private void verifyFrozenBrokers(Map<String,List<String>> expectedGrants)throws Exception{
        try(var executor=Executors.newFixedThreadPool(brokerNodes.size())){
            var observations=new ArrayList<java.util.concurrent.Future<StreamHead>>();
            for(String node:brokerNodes)observations.add(executor.submit(()->verifyFrozenBroker(node,expectedGrants)));
            StreamHead common=null;
            for(var observation:observations){
                StreamHead head;
                try{head=observation.get();}
                catch(ExecutionException failed){
                    if(failed.getCause() instanceof IllegalStateException refused)throw refused;
                    throw refused("RABBIT_OFFLINE_BROKER_AUTHORITY_UNVERIFIED");
                }
                if(common!=null&&!common.equals(head))throw refused("RABBIT_OFFLINE_BROKER_AUTHORITY_UNVERIFIED");
                common=head;
            }
        }
    }

    private record StreamHead(String leader,long epoch){}

    private StreamHead verifyFrozenBroker(String node,Map<String,List<String>> expectedGrants)throws Exception{
        var status=Codec.JSON.readTree(run(control,"-n",node,"cluster_status","--formatter","json"));
        String cluster=String.valueOf(writer.getServerProperties().get("cluster_name"));
        if(status==null||!status.isObject())throw refused("RABBIT_OFFLINE_BROKER_AUTHORITY_UNVERIFIED");
        String observedCluster=status.path("cluster_name").asText();
        // RabbitMQ defaults the cluster name to each reporting node until an operator assigns a shared name.
        boolean sameAuthority=cluster.equals(observedCluster)||brokerNodes.contains(cluster)&&node.equals(observedCluster);
        if(!sameAuthority
                ||!status.path("partitions").isObject()||!status.path("partitions").isEmpty()
                ||!matchingNodes(status.path("disk_nodes"))||!matchingNodes(status.path("running_nodes")))
            throw refused("RABBIT_OFFLINE_BROKER_AUTHORITY_UNVERIFIED");
        for(String member:brokerNodes){
            if(!"4.3.8".equals(status.path("versions").path(member).path("rabbitmq_version").asText()))
                throw refused("RABBIT_OFFLINE_BROKER_VERSION_UNSUPPORTED");
            var listeners=status.path("listeners").path(member);
            if(!listeners.isArray()||listeners.isEmpty())throw refused("RABBIT_OFFLINE_BROKER_AUTHORITY_UNVERIFIED");
            for(var listener:listeners)
                if(!REVIEWED_LISTENERS.contains(listener.path("protocol").asText()))
                    throw refused("RABBIT_OFFLINE_BROKER_PROTOCOL_UNSUPPORTED");
        }
        requireInternalAuth(node);

        var declared=new TreeMap<String,List<String>>();
        for(var grant:json(control,"-n",node,"list_permissions","--vhost",vhost,"--formatter","json")){
            String user=grant.path("user").asText();
            if(user.isBlank()||!grant.path("read").isTextual()||!"^$".equals(grant.path("configure").asText())
                    ||!"^$".equals(grant.path("write").asText())||declared.put(user,List.of("^$","^$",grant.path("read").asText()))!=null)
                throw refused("RABBIT_OFFLINE_VHOST_ACL_UNVERIFIED");
        }
        if(!declared.equals(expectedGrants))throw refused("RABBIT_OFFLINE_VHOST_ACL_UNVERIFIED");

        var sessions=json(control,"-n",node,"list_connections","user","vhost","client_properties","--formatter","json");
        int live=0;
        for(var session:sessions){
            if(!vhost.equals(session.path("vhost").asText()))continue;
            if(!writerName.equals(session.path("user").asText())||!challengeMatches(session.path("client_properties")))
                throw refused("RABBIT_OFFLINE_WRITER_DRAIN_UNVERIFIED");
            live++;
        }
        if(live!=1)throw refused("RABBIT_OFFLINE_WRITER_DRAIN_UNVERIFIED");
        for(var session:json(streams,"-n",node,"list_stream_connections","user","vhost","--formatter","json"))
            if(vhost.equals(session.path("vhost").asText()))throw refused("RABBIT_OFFLINE_WRITER_DRAIN_UNVERIFIED");

        var members=new TreeSet<String>();
        StreamHead head=null;
        long epoch=-1;
        for(var row:json(streams,"-n",node,"stream_status","--vhost",vhost,"--formatter","json",origin.stream())){
            String member=row.path("node").asText(),role=row.path("role").asText();
            long current=row.path("epoch").asLong(-1);
            if(!members.add(member)||!brokerNodes.contains(member)||current<1||epoch!=-1&&current!=epoch
                    ||!Set.of("writer","replica").contains(role))throw refused("RABBIT_OFFLINE_BROKER_AUTHORITY_UNVERIFIED");
            long first=row.path("first_offset").asLong(-1),last=row.path("offset").asLong(-1);
            long committed=row.path("committed_offset").asLong(-1);
            if(first<0||last<0||committed<0)throw refused("RABBIT_OFFLINE_BROKER_AUTHORITY_UNVERIFIED");
            if(first!=0||last!=0||committed!=0)
                throw refused("RABBIT_OFFLINE_ORIGIN_HEAD_CHANGED");
            epoch=current;
            if("writer".equals(role)){
                if(head!=null)throw refused("RABBIT_OFFLINE_BROKER_AUTHORITY_UNVERIFIED");
                head=new StreamHead(member,epoch);
            }
        }
        if(head==null||!brokerNodes.equals(members))throw refused("RABBIT_OFFLINE_BROKER_AUTHORITY_UNVERIFIED");
        return head;
    }

    private boolean matchingNodes(JsonNode values){
        if(!values.isArray()||values.size()!=brokerNodes.size())return false;
        var actual=new TreeSet<String>();
        for(var node:values)actual.add(node.asText());
        return brokerNodes.equals(actual);
    }

    private boolean challengeMatches(JsonNode properties){
        if(properties.isObject())return challenge.equals(properties.path("connection_name").asText());
        if(!properties.isArray())return false;
        for(var property:properties)
            if(property.isArray()&&property.size()==3&&"connection_name".equals(property.get(0).asText())
                    &&challenge.equals(property.get(2).asText()))return true;
        return false;
    }

    private void requireInternalAuth(String node)throws Exception{
        String[] command=node==null?new String[]{"eval","application:get_env(rabbit, auth_backends)."}
                :new String[]{"-n",node,"eval","application:get_env(rabbit, auth_backends)."};
        if(!"{ok,[rabbit_auth_backend_internal]}".equals(run(control,command)))
            throw refused("RABBIT_OFFLINE_INTERNAL_AUTH_REQUIRED");
    }

    static void requireBusinessMetadata(JsonNode row,String queue,String expectedNonce){
        if(row==null||!queue.equals(row.path("name").asText())||!"classic".equals(row.path("type").asText())
                ||!row.path("durable").asBoolean()||row.path("exclusive").asBoolean(true)||row.path("auto_delete").asBoolean(true)
                ||!expectedNonce.equals(row.path("arguments").path(NONCE_ARGUMENT).asText())
                ||!"reject-publish".equals(row.path("arguments").path("x-overflow").asText())
                ||row.path("arguments").size()!=3)
            throw refused("RABBIT_OFFLINE_BUSINESS_QUEUE_CHANGED");
    }

    String identityHash(){
        return Codec.sha256("RABBIT_STREAM_V1:"+writer.getServerProperties().get("cluster_name")+":"+vhost+":"+origin.stream());
    }

    String progress(){return "RABBIT_V1:0:"+Codec.sha256(origin.body());}

    @Override public void close(){
        try{writer.abort();}finally{audit.close();}
    }

    private static Path tool(Path directory,String name){
        Path file=directory.resolve(name);
        if(!Files.isRegularFile(file)||!Files.isExecutable(file))throw refused("RABBIT_OFFLINE_BROKER_TOOLS_REQUIRED");
        return file;
    }

    private JsonNode json(Path executable,String... args)throws Exception{
        var value=Codec.JSON.readTree(run(executable,args));
        if(!value.isArray())throw refused("RABBIT_OFFLINE_BROKER_AUTHORITY_UNVERIFIED");
        return value;
    }

    private String run(Path executable,String... args)throws Exception{
        long budget=Math.min(brokerNodes.size()==3?8000:4000,remainingMillis());
        var command=new ArrayList<>(List.of(executable.toString(),"-q"));
        command.addAll(List.of(args));
        var process=new ProcessBuilder(command).redirectError(ProcessBuilder.Redirect.DISCARD).start();
        process.getOutputStream().close();
        try{
            var output=new CompletableFuture<byte[]>();
            Thread.ofPlatform().daemon().start(()->{
                try(var stream=process.getInputStream()){output.complete(stream.readNBytes(65_537));}
                catch(Exception failed){output.completeExceptionally(failed);}
            });
            if(!process.waitFor(budget,TimeUnit.MILLISECONDS)||process.exitValue()!=0)
                throw refused("RABBIT_OFFLINE_BROKER_AUTHORITY_UNVERIFIED");
            var bytes=output.get(Math.min(500,remainingMillis()),TimeUnit.MILLISECONDS);
            if(bytes.length>65_536)throw refused("RABBIT_OFFLINE_BROKER_AUTHORITY_UNVERIFIED");
            return new String(bytes,StandardCharsets.UTF_8).trim();
        }finally{if(process.isAlive())process.destroyForcibly();}
    }

    private long remainingMillis(){
        long remaining=TimeUnit.NANOSECONDS.toMillis(deadline-System.nanoTime());
        if(remaining<1)throw refused("RABBIT_OFFLINE_REVIEW_TIMED_OUT");
        return remaining;
    }

    private static IllegalStateException refused(String code){return new IllegalStateException(code);}
}
