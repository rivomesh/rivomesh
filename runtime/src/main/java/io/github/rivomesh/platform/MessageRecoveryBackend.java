package io.github.rivomesh.platform;

import io.github.rivomesh.cdc.MessageReceiptReviewAccess;
import io.github.rivomesh.cdc.MessageNoticePlanning;
import io.github.rivomesh.cdc.PublicationOwnership;
import io.github.rivomesh.cdc.MessageReceiptReview;

import java.util.Map;
import java.util.function.Predicate;

/** Operations provided by the V1 message recovery adapter. */
public interface MessageRecoveryBackend {
    default MessageReceiptReview.Observation reviewMessageReceipts(TaskDefinition task,String subscription,long generation)throws Exception{
        return MessageReceiptReviewAccess.inspect(task.pipeline,subscription,generation);
    }
    default Map<String,Object> reviewPublicationReceipt(TaskDefinition task,PublicationOwnership.Scope scope,
            MessageNoticePlanning.Predecessor predecessor,String key,Predicate<PublicationOwnership.MemberWitness> verifyMember)throws Exception{
        return MessageReceiptReviewAccess.inspectPublication(task.pipeline,scope,predecessor,key,verifyMember);
    }
    default MessageNoticePlanning.Prepared planMessageNotice(TaskDefinition task,MessageNoticePlanning.TaskScope scope,
            MessageNoticePlanning.Administrator administrator,MessageNoticePlanning.Predecessor predecessor,
            MessageNoticePlanning.TopicReservation topic)throws Exception{
        return MessageNoticePlanning.inspect(task.pipeline,scope,administrator,predecessor,topic);
    }
}
