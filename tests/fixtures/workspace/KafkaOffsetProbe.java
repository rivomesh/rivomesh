package io.github.rivomesh.cdc;

import java.util.Optional;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.internals.KafkaFutureImpl;

/** An expired batch budget must still expose completed partitions, including zero. */
public final class KafkaOffsetProbe {
    private static void check(String expected, KafkaFutureImpl<ListOffsetsResultInfo> result) throws Exception {
        String actual=KafkaTopicCatalog.offset(result,System.nanoTime()-1);
        if(!expected.equals(actual))throw new AssertionError(expected+" != "+actual);
    }

    public static void main(String[] args) throws Exception {
        if(!"0".equals(KafkaTopicCatalog.lag("0","0","0"))
                || !"9223372036854775806".equals(KafkaTopicCatalog.lag("0","9223372036854775807","1"))
                || !"OUT_OF_RANGE".equals(KafkaTopicCatalog.lag("2","3","1"))
                || !"OUT_OF_RANGE".equals(KafkaTopicCatalog.lag("0","3","4"))
                || !"MISSING".equals(KafkaTopicCatalog.lag("0","0","MISSING"))
                || !"FORBIDDEN".equals(KafkaTopicCatalog.lag("0","0","FORBIDDEN"))
                || !"TIMEOUT".equals(KafkaTopicCatalog.lag("0","TIMEOUT","0"))) throw new AssertionError();
        check("TIMEOUT",new KafkaFutureImpl<>());
        var denied=new KafkaFutureImpl<ListOffsetsResultInfo>();
        denied.completeExceptionally(new TopicAuthorizationException("denied"));
        check("FORBIDDEN",denied);
        var failed=new KafkaFutureImpl<ListOffsetsResultInfo>();
        failed.completeExceptionally(new IllegalStateException());
        check("UNAVAILABLE",failed);
        for(long value:new long[]{-1,0,Long.MAX_VALUE}){
            var ready=new KafkaFutureImpl<ListOffsetsResultInfo>();
            ready.complete(new ListOffsetsResultInfo(value,-1,Optional.empty()));
            check(value<0?"MISSING":Long.toString(value),ready);
        }
        System.out.println("PASS Kafka partial deadline, missing, denied, unavailable, zero and 64-bit offset");
    }
}
