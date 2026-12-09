package io.github.rivomesh.api;

import java.nio.file.Path;
import java.util.Set;

/** Native evidence and write exclusion for a destination prepared before task admission. */
public interface PreparedMessageTarget {
    record Origin(String virtualHost, String stream, String eventId, String body) {}
    record Review(String status, String code, String writeGate, String targetId, String virtualHost,
                  String receiptStream, Long nativeOffset, String action) {}

    Origin expectedOrigin(String pipeline, String target, String generation, String nonce);

    Review reviewOrigin(ConnectorProvider.Settings target, boolean incremental, String pipeline,
                        String targetId, String generation, String nonce, String auditor, String password);

    record Configuration(ConnectorProvider.Settings target, boolean incremental, String ownerNode) {}

    interface Admission {
        void validateDestination(ConnectorProvider.Settings target);
        void validate(Configuration configuration);
        String ownerReservation(Configuration configuration);
        String initialProgress(Origin origin);
    }

    default Admission preparedAdmission() { return null; }

    void validatePreparedProgress(String progress);

    interface WriteExclusion extends AutoCloseable {
        String identityHash();
        String progress();
        void verifyStillExclusive() throws Exception;
        @Override void close();
    }

    WriteExclusion acquireExclusion(ConnectorProvider.Settings target, String pipeline, String generation,
                                    Set<String> channels, Path tools, long deadlineNanos) throws Exception;
}
