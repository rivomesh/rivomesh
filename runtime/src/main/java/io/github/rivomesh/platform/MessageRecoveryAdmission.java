package io.github.rivomesh.platform;

import io.github.rivomesh.MessageRecoveryV1;
import io.github.rivomesh.cdc.BrokerMessageBindings;
import io.github.rivomesh.platform.TaskService.Conflict;

/** Admission checks for the original fixed-destination recovery profile. */
final class MessageRecoveryAdmission {
    private MessageRecoveryAdmission() {}

    static boolean strictFixedMessageRoutes(PlatformConfig config) {
        return config.cluster != null && config.cluster.ratis != null && config.cluster.ratis.fixedMessageRoutes;
    }

    static void validateTask(PlatformConfig config, TaskDefinition task) {
        boolean ratisPublicationAuthority = config.cluster != null && config.cluster.ratis != null
                && config.cluster.ratis.commandKey != null && config.publicationOwnershipEvidence;
        if(task.pipeline.publicationHistoryFromFirstSend
                && (config.cluster==null || !config.cluster.sharedTasks && !ratisPublicationAuthority))
            throw new Conflict(MessageRecoveryV1.HISTORY_ORIGIN_MANAGED_GRANT_REQUIRED);
        if (strictFixedMessageRoutes(config) && task.pipeline.targets.stream()
                .anyMatch(target -> target.physicalMessageTarget()
                        && (target.messaging.physicalTopic == null
                        || !task.pipeline.publicationHistoryFromFirstSend && !target.fixedMessageAppend()))) {
            throw new Conflict(MessageRecoveryV1.RATIS_FIXED_MESSAGE_PROFILE_REQUIRED);
        }
        if (!strictFixedMessageRoutes(config) || !ratisPublicationAuthority) {
            for (var target : task.pipeline.targets) {
                if (target.fixedMessageAppend())
                    throw new Conflict(BrokerMessageBindings.physicalTopicProfile(target.productId()).codes().clusterRequired());
            }
        }
    }
}
