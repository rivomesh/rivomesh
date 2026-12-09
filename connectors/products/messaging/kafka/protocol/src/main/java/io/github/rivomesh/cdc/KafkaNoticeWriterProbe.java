package io.github.rivomesh.cdc;

import io.github.rivomesh.api.MessageNoticeTransport.Writer;
import io.github.rivomesh.api.MessageNoticeTransport.WriterReview;
import io.github.rivomesh.api.MessageNoticeTransport.WriterScope;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeTopicsOptions;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.acl.AccessControlEntryFilter;
import org.apache.kafka.common.acl.AclBindingFilter;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.acl.AclPermissionType;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.resource.ResourcePatternFilter;
import org.apache.kafka.common.resource.ResourceType;

/** Native effective permissions for the two reviewed principals and two exact physical topics. */
public final class KafkaNoticeWriterProbe {
    private static final Duration BUDGET=Duration.ofSeconds(6),CLOSE=Duration.ofMillis(250);
    private static final Set<AclOperation> READ_ONLY=Set.of(AclOperation.DESCRIBE,AclOperation.DESCRIBE_CONFIGS,AclOperation.READ);
    private static final Set<AclOperation> NOTICE_WRITER=Set.of(AclOperation.DESCRIBE,AclOperation.WRITE);

    record Permissions(Set<AclOperation> reviewerControl,Set<AclOperation> writerControl,Set<AclOperation> writerBusiness) {}
    private static final class Blocked extends RuntimeException {
        Blocked(String code){super(code);}
    }

    private KafkaNoticeWriterProbe(){}

    static WriterReview inspect(KafkaMessagePublisher.Settings target, WriterScope scope, Writer writerIdentity)
            throws InterruptedException {
        String username = writerIdentity.username(), password = writerIdentity.password();
        List<String> endpoints = writerIdentity.endpoints();
        if(!"SASL_SSL".equals(target.securityProtocol())
                ||!Set.of("SCRAM-SHA-256","SCRAM-SHA-512").contains(target.saslMechanism()))
            return blocked("KAFKA_NOTICE_WRITER_SCRAM_TLS_REQUIRED");
        if (!username(target.username()) || username.equals(target.username()) || password.equals(target.password()))
            return blocked("KAFKA_NOTICE_WRITER_CREDENTIAL_REUSED");
        Admin reviewer=null,writer=null;
        try{
            long deadline=System.nanoTime()+BUDGET.toNanos();
            var settings=KafkaMessagePublisher.connectionProperties(target);
            settings.setProperty("ssl.endpoint.identification.algorithm","https");
            reviewer=Admin.create(settings);
            var separate=KafkaMessagePublisher.connectionProperties(target);
            separate.setProperty("ssl.endpoint.identification.algorithm","https");
            separate.setProperty("bootstrap.servers",String.join(",",endpoints));
            separate.setProperty("client.id","rivomesh-kafka-notice-writer-check");
            KafkaMessagePublisher.configureSasl(separate,target.saslMechanism(),username,password);
            writer=Admin.create(separate);
            Permissions before=observe(reviewer,writer,target.topic(),scope,deadline);
            Permissions after=observe(reviewer,writer,target.topic(),scope,deadline);
            WriterReview result=evaluate(before,after);
            if(!"VERIFIED_AT_REVIEW".equals(result.status()))return result;
            String digest=Codec.sha256(Codec.encode(List.of("kafka-notice-writer-v1",scope.approvalSha256(),
                    target.username(),username,target.saslMechanism(),
                    before.reviewerControl().stream().sorted().toList(),before.writerControl().stream().sorted().toList(),
                    before.writerBusiness().stream().sorted().toList())));
            Boolean physical=null;
            if(target.physicalTopic()!=null){
                exclusiveControlAcl(reviewer,scope.controlName(),username,deadline);
                physical=physicalTransactions(reviewer,deadline)&&physicalTransactions(writer,deadline);
            }
            return new WriterReview(result.status(),result.code(),digest,physical);
        }catch(Blocked failure){
            return blocked(failure.getMessage());
        }catch(InterruptedException interrupted){
            Thread.currentThread().interrupt();
            throw interrupted;
        }catch(Exception unavailable){
            return blocked("KAFKA_NOTICE_WRITER_NATIVE_AUTHORIZATION_UNAVAILABLE");
        }finally{
            try{if(writer!=null)writer.close(CLOSE);}
            finally{if(reviewer!=null)reviewer.close(CLOSE);}
        }
    }

    private static void exclusiveControlAcl(Admin reviewer,String control,String writer,long deadline)throws Exception{
        var filter=new AclBindingFilter(new ResourcePatternFilter(ResourceType.TOPIC,control,PatternType.MATCH),
                AccessControlEntryFilter.ANY);
        boolean exactWriter=false;
        for(var binding:await(reviewer.describeAcls(filter).values(),deadline)){
            var entry=binding.entry();
            if(entry.permissionType()!=AclPermissionType.ALLOW||READ_ONLY.contains(entry.operation()))continue;
            if(entry.operation()!=AclOperation.WRITE||!entry.principal().equals("User:"+writer)
                    ||binding.pattern().patternType()!=PatternType.LITERAL||!control.equals(binding.pattern().name()))
                throw new Blocked("KAFKA_NOTICE_WRITER_CONTROL_TOPIC_NOT_EXCLUSIVE");
            exactWriter=true;
        }
        if(!exactWriter)throw new Blocked("KAFKA_NOTICE_WRITER_CONTROL_TOPIC_NOT_EXCLUSIVE");
    }

    private static boolean physicalTransactions(Admin admin,long deadline)throws Exception{
        var features=await(admin.describeFeatures().featureMetadata(),deadline).finalizedFeatures();
        var metadata=features.get("metadata.version");
        var transaction=features.get("transaction.version");
        // Kafka 4.1-IV0 or newer with Transaction V2. The sender independently enforces Produce v13.
        return metadata!=null&&metadata.minVersionLevel()>=26&&transaction!=null&&transaction.minVersionLevel()>=2;
    }

    private static Permissions observe(Admin reviewer,Admin writer,String businessName,WriterScope scope,
                                       long deadline)throws Exception {
        String expectedCluster=scope.clusterSha256(),controlName=scope.controlName();
        String reviewerCluster=cluster(reviewer,expectedCluster,deadline),writerCluster=cluster(writer,expectedCluster,deadline);
        var reviewerTopics=reviewer.describeTopics(List.of(businessName,controlName),new DescribeTopicsOptions().includeAuthorizedOperations(true)).topicNameValues();
        var writerTopics=writer.describeTopics(List.of(businessName,controlName),new DescribeTopicsOptions().includeAuthorizedOperations(true)).topicNameValues();
        var identity=scope;
        permissions(reviewerTopics.get(businessName),businessName,reviewerCluster,identity.businessTopicSha256(),deadline);
        return new Permissions(
                permissions(reviewerTopics.get(controlName),controlName,reviewerCluster,identity.controlTopicSha256(),deadline),
                permissions(writerTopics.get(controlName),controlName,writerCluster,identity.controlTopicSha256(),deadline),
                permissions(writerTopics.get(businessName),businessName,writerCluster,identity.businessTopicSha256(),deadline));
    }

    private static String cluster(Admin admin,String expected,long deadline)throws Exception {
        String value=await(admin.describeCluster().clusterId(),deadline);
        if(value==null||!expected.equals(Codec.sha256("KAFKA:"+value)))throw new Blocked("KAFKA_NOTICE_WRITER_PHYSICAL_TOPIC_CHANGED");
        return value;
    }

    private static Set<AclOperation> permissions(KafkaFuture<TopicDescription> future,String name,String cluster,
                                                 String expectedIdentity,long deadline)throws Exception {
        // A denied DESCRIBE alone does not prove the principal lacks WRITE.
        TopicDescription description=await(future,deadline);
        if(description==null||!name.equals(description.name())||description.isInternal()
                ||description.topicId()==null||Uuid.ZERO_UUID.equals(description.topicId())
                ||!expectedIdentity.equals(KafkaPublicationProbe.topicIdentity(cluster,description.topicId())))
            throw new Blocked("KAFKA_NOTICE_WRITER_PHYSICAL_TOPIC_CHANGED");
        Set<AclOperation> permissions=description.authorizedOperations();
        if(!known(permissions)||!permissions.contains(AclOperation.DESCRIBE))
            throw new Blocked("KAFKA_NOTICE_WRITER_NATIVE_AUTHORIZATION_UNAVAILABLE");
        return Set.copyOf(permissions);
    }

    static WriterReview evaluate(Permissions before,Permissions after){
        if(!before.equals(after))return blocked("KAFKA_NOTICE_WRITER_AUTHORIZATION_CHANGED");
        if(!known(before.reviewerControl())||!known(before.writerControl())||!known(before.writerBusiness())
                ||!before.reviewerControl().contains(AclOperation.DESCRIBE)||!before.writerControl().contains(AclOperation.DESCRIBE)
                ||!before.writerBusiness().contains(AclOperation.DESCRIBE))
            return blocked("KAFKA_NOTICE_WRITER_NATIVE_AUTHORIZATION_UNAVAILABLE");
        if(!READ_ONLY.containsAll(before.reviewerControl()))
            return blocked("KAFKA_NOTICE_WRITER_REVIEWER_CAN_MUTATE_CONTROL");
        if(!NOTICE_WRITER.equals(before.writerControl()))
            return blocked("KAFKA_NOTICE_WRITER_CONTROL_ACL_UNSUPPORTED");
        if(!READ_ONLY.containsAll(before.writerBusiness()))
            return blocked("KAFKA_NOTICE_WRITER_CAN_MUTATE_BUSINESS");
        return new WriterReview("VERIFIED_AT_REVIEW","KAFKA_NOTICE_WRITER_EFFECTIVE_PERMISSIONS_VERIFIED");
    }

    private static boolean known(Collection<AclOperation> operations){
        return operations!=null&&operations.stream().allMatch(operation->operation!=null
                &&operation!=AclOperation.UNKNOWN&&operation!=AclOperation.ANY&&operation!=AclOperation.ALL);
    }

    private static boolean username(String user){return user!=null&&user.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}");}
    private static WriterReview blocked(String code){return new WriterReview("BLOCKED",code);}

    private static <T>T await(KafkaFuture<T> future,long deadline)throws Exception {
        if(future==null)throw new Blocked("KAFKA_NOTICE_WRITER_NATIVE_AUTHORIZATION_UNAVAILABLE");
        long remaining=deadline-System.nanoTime();
        if(remaining<=0)throw new Blocked("KAFKA_NOTICE_WRITER_NATIVE_AUTHORIZATION_UNAVAILABLE");
        return future.get(remaining,TimeUnit.NANOSECONDS);
    }
}
