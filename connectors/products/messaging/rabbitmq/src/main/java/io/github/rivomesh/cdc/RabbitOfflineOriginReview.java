package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.Delivery;
import io.github.rivomesh.api.ConnectorProvider;
import io.github.rivomesh.api.PreparedMessageTarget.Origin;
import io.github.rivomesh.api.PreparedMessageTarget.Review;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/** Reviews a prepared Rabbit origin without declaring a queue or modifying the pipeline journal. */
public final class RabbitOfflineOriginReview {
    private static final Duration DEADLINE = Duration.ofSeconds(10);
    private static final String WRITE_GATE = "RABBIT_OFFLINE_APPEND_REQUIRES_ACTIVATION";

    record Profile(String url, String username, String password, String adminUrl, boolean retainReceipts,
                   java.util.List<String> endpoints, int replicas, boolean incremental, String offlineOrigin, String ca) {
        static Profile from(ConnectorProvider.Settings settings, boolean incremental) {
            var options = settings.options();
            return new Profile(settings.endpoint(), settings.username(), settings.credential(), options.get("adminUrl"),
                    Boolean.parseBoolean(options.get("retainReceipts")), settings.fallbackEndpoints(),
                    Integer.parseInt(options.getOrDefault("replicas", "1")), incremental, options.get("offlineOrigin"), options.get("tlsTrustCertsFilePath"));
        }

        @Override public String toString() { return "Prepared RabbitMQ destination"; }
    }

    private RabbitOfflineOriginReview() {}

    public static Origin expected(String pipeline,String target,String generation,String nonce){
        if(generation==null||!generation.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
                ||nonce==null||!nonce.matches("[a-f0-9]{64}"))
            throw refused("RABBIT_OFFLINE_ORIGIN_INPUT_INVALID");
        String binding="rivomesh:"+Codec.sha256(pipeline+":"+target+":"+generation);
        String digest=Codec.sha256(binding);
        String event=Codec.sha256(binding+":"+nonce+":PUBLICATION_START");
        return new Origin("rivo.offline."+digest.substring(0,32),RabbitReceiptStream.streamName(binding),
                event,"RIVOMESH_RABBIT_OFFLINE_START_V1\n"+binding+"\n"+event+"\n"+nonce);
    }

    static Review review(Profile target,String pipeline,String targetId,String generation,String nonce,
                         String auditor,String password){
        Origin origin=null;
        try{
            origin=expected(pipeline,targetId,generation,nonce);
            var factory=connectionFactory(target,origin,auditor,password);
            long until=System.nanoTime()+DEADLINE.toNanos();
            try(var audit=new Audit(URI.create(target.adminUrl),auditor,password,until,target.ca())){
                requireAcl(audit,target,origin);
                requireQueue(audit,origin,nonce);
                try(var writer=factory.newConnection("rivomesh-origin-review")){
                    verifyMarker(writer,audit,origin,until);
                    requireAcl(audit,target,origin);
                    requireQueue(audit,origin,nonce);
                }
            }
            return result("MARKER_OBSERVED","RABBIT_OFFLINE_ORIGIN_HEAD_UNVERIFIED",targetId,origin,0L,
                    "The marker is retained. Verify the committed stream head on the broker and complete the activation controls before enabling append.");
        }catch(ProbeRefused refused){
            return result("BLOCKED",refused.getMessage(),targetId,origin,null,action(refused.getMessage()));
        }catch(InterruptedException stopped){
            Thread.currentThread().interrupt();
            return result("BLOCKED","RABBIT_OFFLINE_REVIEW_INTERRUPTED",targetId,origin,null,"Retry the native broker review.");
        }catch(Exception unavailable){
            return result("BLOCKED","RABBIT_OFFLINE_REVIEW_UNVERIFIED",targetId,origin,null,
                    "Verify the direct broker connection, independent audit login and retained receipt, then retry.");
        }
    }

    static ConnectionFactory connectionFactory(Profile target,Origin origin,String auditor,String password)throws Exception{
        if(!target.retainReceipts
                ||!target.endpoints.isEmpty()||target.replicas!=1
                ||!target.incremental)
            throw refused("RABBIT_OFFLINE_PROFILE_REQUIRED");
        if(auditor==null||auditor.isBlank()||auditor.equals(target.username)||auditor.contains(":")
                ||password==null||password.isEmpty())throw refused("RABBIT_OFFLINE_AUDIT_AUTHORITY_REQUIRED");
        var factory=new ConnectionFactory();
        factory.setUri(target.url);
        var management=URI.create(target.adminUrl);
        var wire=URI.create(target.url);
        if(!origin.virtualHost().equals(factory.getVirtualHost()))throw refused("RABBIT_OFFLINE_DEDICATED_VHOST_REQUIRED");
        if("amqps".equals(wire.getScheme())){
            factory.useSslProtocol(io.github.rivomesh.api.BrokerCa.context(target.ca()));
            factory.enableHostnameVerification();
        }
        else if(!loopback(wire.getHost())||!loopback(management.getHost()))throw refused("RABBIT_OFFLINE_SECURE_ENDPOINT_REQUIRED");
        factory.setUsername(target.username);
        factory.setPassword(target.password);
        factory.setAutomaticRecoveryEnabled(false);
        factory.setTopologyRecoveryEnabled(false);
        factory.setConnectionTimeout(1500);
        factory.setHandshakeTimeout(1500);
        factory.setChannelRpcTimeout(1800);
        factory.setShutdownTimeout(500);
        return factory;
    }

    private static boolean loopback(String host){return java.util.Set.of("127.0.0.1","localhost","::1","[::1]").contains(host);}

    static void requireAcl(Audit audit,Profile target,Origin origin)throws Exception{
        var nodes=audit.get("/api/nodes");
        if(!nodes.isArray()||nodes.size()!=1||!nodes.get(0).path("running").asBoolean()
                ||nodes.get(0).path("name").asText().isBlank())
            throw refused("RABBIT_OFFLINE_SINGLE_BROKER_REQUIRED");
        requirePermissions(audit,target,origin,false);
    }

    static java.util.Map<String,java.util.List<String>> requirePermissions(
            Audit audit,Profile target,Origin origin,boolean frozen)throws Exception{
        var permissions=audit.get("/api/vhosts/"+origin.virtualHost()+"/permissions");
        if(!permissions.isArray()||permissions.isEmpty()||permissions.size()>32)throw refused("RABBIT_OFFLINE_VHOST_ACL_UNVERIFIED");
        boolean writer=false;
        var grants=new java.util.TreeMap<String,java.util.List<String>>();
        for(var grant:permissions){
            if(!origin.virtualHost().equals(grant.path("vhost").asText())
                    ||!grant.path("user").isTextual()||!grant.path("configure").isTextual()
                    ||!grant.path("write").isTextual()||!grant.path("read").isTextual())
                throw refused("RABBIT_OFFLINE_VHOST_ACL_UNVERIFIED");
            String user=grant.path("user").asText(),configure=grant.path("configure").asText(),write=grant.path("write").asText();
            if(grants.put(user,java.util.List.of(configure,write,grant.path("read").asText()))!=null)
                throw refused("RABBIT_OFFLINE_VHOST_ACL_UNVERIFIED");
            if(target.username.equals(user)){
                if(frozen?(!"^$".equals(write)||!"^$".equals(configure))
                        :(!"^amq\\.default$".equals(write)||configure.isBlank()
                          ||target.offlineOrigin!=null&&!"^$".equals(configure)))
                    throw refused("RABBIT_OFFLINE_VHOST_ACL_UNVERIFIED");
                writer=true;
            }else if(!"^$".equals(configure)||!"^$".equals(write)){
                throw refused("RABBIT_OFFLINE_EXTRA_WRITER");
            }
        }
        var limits=audit.get("/api/vhost-limits/"+origin.virtualHost());
        if(!writer||!limits.isArray()||limits.size()!=1
                ||!origin.virtualHost().equals(limits.get(0).path("vhost").asText())
                ||limits.get(0).path("value").path("max-connections").asInt(-1)!=1)
            throw refused("RABBIT_OFFLINE_DRAIN_LIMIT_REQUIRED");
        for(String inventory:java.util.List.of("/api/policies/","/api/operator-policies/")){
            var entries=audit.get(inventory+origin.virtualHost());
            if(!entries.isArray()||!entries.isEmpty())throw refused("RABBIT_OFFLINE_VHOST_POLICY_PRESENT");
        }
        var parameters=audit.get("/api/parameters");
        if(!parameters.isArray())throw refused("RABBIT_OFFLINE_VHOST_POLICY_PRESENT");
        for(var parameter:parameters)
            if(origin.virtualHost().equals(parameter.path("vhost").asText())
                    &&!"vhost-limits".equals(parameter.path("component").asText()))
                throw refused("RABBIT_OFFLINE_VHOST_POLICY_PRESENT");
        return grants;
    }

    private static void requireQueue(Audit audit,Origin origin,String nonce)throws Exception{
        requireOriginMetadata(audit,origin,nonce);
        var queues=audit.get("/api/queues/"+origin.virtualHost()+"?disable_stats=true&page=1&page_size=2");
        var items=queues.isArray()?queues:queues.path("items");
        if(!items.isArray()||items.size()!=1||!origin.stream().equals(items.get(0).path("name").asText())
                ||!queues.isArray()&&queues.path("total_count").asInt(-1)!=1)
            throw refused("RABBIT_OFFLINE_PREEXISTING_QUEUE");
    }

    static void requireOriginMetadata(Audit audit,Origin origin,String nonce)throws Exception{
        requireOriginMetadata(audit,origin,nonce,1);
    }

    static void requireOriginMetadata(Audit audit,Origin origin,String nonce,int brokerCount)throws Exception{
        var metadata=audit.get("/api/queues/"+origin.virtualHost()+"/"+origin.stream()+"?disable_stats=true");
        var arguments=metadata.path("arguments");
        if(!origin.stream().equals(metadata.path("name").asText())||!origin.virtualHost().equals(metadata.path("vhost").asText())
                ||!"stream".equals(metadata.path("type").asText())||!metadata.path("durable").asBoolean()
                ||metadata.path("exclusive").asBoolean(true)||metadata.path("auto_delete").asBoolean(true)
                ||!nonce.equals(arguments.path("x-rivomesh-offline-nonce").asText())
                ||arguments.path("x-initial-cluster-size").asInt(-1)!=brokerCount
                ||arguments.path("x-max-length-bytes").asLong(-1)!=RabbitReceiptStream.LIMIT
                ||arguments.path("x-stream-max-segment-size-bytes").asLong(-1)!=RabbitReceiptStream.SEGMENT
                ||arguments.has("x-max-age")||arguments.has("x-expires"))
            throw refused("RABBIT_OFFLINE_ORIGIN_METADATA_CHANGED");
    }

    static void verifyMarker(Connection writer,Audit audit,Origin origin,long until)throws Exception{
        String nativeCluster=java.util.Objects.toString(writer.getServerProperties().get("cluster_name"),"");
        if(nativeCluster.isBlank()||!nativeCluster.equals(audit.get("/api/overview").path("cluster_name").asText()))
            throw refused("RABBIT_OFFLINE_BROKER_MISMATCH");
        var marker=readNative(writer,origin,0L,until);
        if(RabbitReceiptStream.offset(marker)!=0||!origin.eventId().equals(marker.getProperties().getMessageId())
                ||marker.getBody().length>512||!origin.body().equals(new String(marker.getBody(),StandardCharsets.UTF_8)))
            throw refused("RABBIT_OFFLINE_ORIGIN_RECORD_CHANGED");
        // AMQP "last" starts at the final chunk, which can contain multiple messages.
        // It can prove later history exists, but a first delivery at zero cannot prove its absence.
        var last=readNative(writer,origin,"last",until);
        if(RabbitReceiptStream.offset(last)>0)throw refused("RABBIT_OFFLINE_ORIGIN_HISTORY_PRESENT");
    }

    private static Delivery readNative(Connection writer,Origin origin,Object offset,long until)throws Exception{
        var channel=writer.createChannel();
        try {
            channel.basicQos(1);
            var delivered=new CompletableFuture<Delivery>();
            channel.basicConsume(origin.stream(),false,Map.of("x-stream-offset",offset),
                    (tag,message)->delivered.complete(message),tag->delivered.cancel(false));
            return delivered.get(remaining(until),TimeUnit.MILLISECONDS);
        }finally{try{channel.abort();}catch(Exception ignored){/* No stream delivery is acknowledged. */}}
    }

    static final class Audit implements AutoCloseable{
        private final HttpClient http;
        private final URI endpoint;
        private final String authorization;
        private final long deadline;
        Audit(URI endpoint,String username,String password,long deadline,String ca){
            http=HttpClient.newBuilder().connectTimeout(Duration.ofMillis(1400))
                    .sslContext(io.github.rivomesh.api.BrokerCa.context(ca)).build();
            this.endpoint=endpoint;
            authorization="Basic "+Base64.getEncoder().encodeToString((username+":"+password).getBytes(StandardCharsets.UTF_8));
            this.deadline=deadline;
        }
        JsonNode get(String path)throws Exception{
            long budget=remaining(deadline);
            var request=HttpRequest.newBuilder(endpoint.resolve(path)).timeout(Duration.ofMillis(budget))
                    .header("Authorization",authorization).header("Accept","application/json").GET().build();
            var pending=http.sendAsync(request,ignored->RabbitReceiptStream.managementBody());
            try{
                var result=pending.get(budget,TimeUnit.MILLISECONDS);
                if(result.statusCode()==401||result.statusCode()==403)
                    throw refused("RABBIT_OFFLINE_AUDIT_AUTHORITY_REQUIRED");
                if(result.statusCode()!=200)throw refused("RABBIT_OFFLINE_MANAGEMENT_SCOPE_UNVERIFIED");
                return Codec.JSON.readTree(result.body());
            }finally{if(!pending.isDone())pending.cancel(true);}
        }
        @Override public void close(){http.shutdownNow();}
    }

    private static long remaining(long deadline){
        long duration=TimeUnit.NANOSECONDS.toMillis(deadline-System.nanoTime());
        if(duration<1)throw refused("RABBIT_OFFLINE_REVIEW_TIMED_OUT");
        return Math.min(1800,duration);
    }

    private static Review result(String status,String code,String target,Origin origin,Long offset,String action){
        return new Review(status,code,WRITE_GATE,target,origin==null?null:origin.virtualHost(),origin==null?null:origin.stream(),offset,action);
    }

    private static String action(String code){
        return switch(code){
            case "RABBIT_OFFLINE_DRAIN_LIMIT_REQUIRED" -> "Set the initial dedicated vhost maximum connections to one and disconnect all prior sockets.";
            case "RABBIT_OFFLINE_EXTRA_WRITER","RABBIT_OFFLINE_VHOST_ACL_UNVERIFIED" -> "Keep one publisher in the dedicated vhost and remove all other configure and write grants.";
            case "RABBIT_OFFLINE_AUDIT_AUTHORITY_REQUIRED" -> "Supply a separate RabbitMQ administrator audit login through the review environment variables.";
            case "RABBIT_OFFLINE_ORIGIN_HISTORY_PRESENT","RABBIT_OFFLINE_ORIGIN_RECORD_CHANGED","RABBIT_OFFLINE_ORIGIN_METADATA_CHANGED" ->
                    "Verify the installer nonce and exact native offset-zero marker. Use a fresh dedicated origin when existing history is uncertain.";
            default -> "Review the configuration and dedicated RabbitMQ vhost before retrying.";
        };
    }

    private static ProbeRefused refused(String code){return new ProbeRefused(code);}
    private static final class ProbeRefused extends IllegalStateException{
        private ProbeRefused(String code){super(code);}
    }
}
