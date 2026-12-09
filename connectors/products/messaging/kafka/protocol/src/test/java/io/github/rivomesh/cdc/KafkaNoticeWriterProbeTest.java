package io.github.rivomesh.cdc;

import io.github.rivomesh.cdc.KafkaNoticeWriterProbe.Permissions;
import org.apache.kafka.common.acl.AclOperation;
import org.junit.jupiter.api.Test;

import java.util.Set;

import static org.apache.kafka.common.acl.AclOperation.*;
import static org.junit.jupiter.api.Assertions.assertEquals;

class KafkaNoticeWriterProbeTest {
    private static final Set<AclOperation> OBSERVER=Set.of(DESCRIBE,READ,DESCRIBE_CONFIGS);
    private static final Set<AclOperation> WRITER=Set.of(DESCRIBE,WRITE);
    private static final Permissions VERIFIED=new Permissions(OBSERVER,WRITER,Set.of(DESCRIBE));

    @Test void requiresAnIdenticalCompleteBrokerReadForBothIdentities(){
        assertEquals("VERIFIED_AT_REVIEW",KafkaNoticeWriterProbe.evaluate(VERIFIED,VERIFIED).status());
        assertEquals("KAFKA_NOTICE_WRITER_AUTHORIZATION_CHANGED",KafkaNoticeWriterProbe.evaluate(
                VERIFIED,new Permissions(OBSERVER,WRITER,Set.of(DESCRIBE,READ))).code());
        blocked("KAFKA_NOTICE_WRITER_NATIVE_AUTHORIZATION_UNAVAILABLE",new Permissions(OBSERVER,WRITER,Set.of()));
        blocked("KAFKA_NOTICE_WRITER_NATIVE_AUTHORIZATION_UNAVAILABLE",new Permissions(OBSERVER,null,Set.of(DESCRIBE)));
        blocked("KAFKA_NOTICE_WRITER_NATIVE_AUTHORIZATION_UNAVAILABLE",new Permissions(Set.of(DESCRIBE,UNKNOWN),WRITER,Set.of(DESCRIBE)));
    }

    @Test void refusesControlOrBusinessMutationByTheWrongPrincipal(){
        blocked("KAFKA_NOTICE_WRITER_REVIEWER_CAN_MUTATE_CONTROL",new Permissions(Set.of(DESCRIBE,WRITE),WRITER,Set.of(DESCRIBE)));
        blocked("KAFKA_NOTICE_WRITER_CAN_MUTATE_BUSINESS",new Permissions(OBSERVER,WRITER,Set.of(DESCRIBE,WRITE)));
        blocked("KAFKA_NOTICE_WRITER_CAN_MUTATE_BUSINESS",new Permissions(OBSERVER,WRITER,Set.of(DESCRIBE,ALTER_CONFIGS)));
        blocked("KAFKA_NOTICE_WRITER_CONTROL_ACL_UNSUPPORTED",new Permissions(OBSERVER,Set.of(DESCRIBE),Set.of(DESCRIBE)));
        blocked("KAFKA_NOTICE_WRITER_CONTROL_ACL_UNSUPPORTED",new Permissions(OBSERVER,Set.of(DESCRIBE,WRITE,DELETE),Set.of(DESCRIBE)));
    }

    private static void blocked(String code,Permissions permissions){
        var result=KafkaNoticeWriterProbe.evaluate(permissions,permissions);
        assertEquals("BLOCKED",result.status());
        assertEquals(code,result.code());
    }
}
