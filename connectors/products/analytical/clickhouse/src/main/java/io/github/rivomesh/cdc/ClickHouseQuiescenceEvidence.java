package io.github.rivomesh.cdc;

import java.util.Map;

/** Evidence recorded by the offline ClickHouse quiescence workflow. */
public final class ClickHouseQuiescenceEvidence {
    private ClickHouseQuiescenceEvidence() {}

    public enum Status {
        OBSERVED_CLEAR, OBSERVATION_CHANGED, PUBLISHER_LOGIN_OPEN, CLIENT_ACTIVITY_PRESENT, BACKGROUND_WORK_PRESENT
    }

    public record Sample(String serverUuid, String publisherUuid, boolean publisherLoginDisabled,
                         Map<String, Long> connectionAndWorkCounters, long publisherQueries, long pendingTargetMutations) {}

    public record Report(ClickHouseDataLayoutRecovery.Report recovery, Status status, Sample first, Sample last) {}

    static Report review(ClickHouseDataLayoutRecovery.Report recovery, Sample first, Sample last) {
        Status status;
        var counters = last.connectionAndWorkCounters();
        if (!first.equals(last)) status = Status.OBSERVATION_CHANGED;
        else if (!last.publisherLoginDisabled()) status = Status.PUBLISHER_LOGIN_OPEN;
        else if (last.publisherQueries() != 0 || counters.get("HTTPConnection") != 1
                || counters.get("TCPConnection") != 0 || counters.get("MySQLConnection") != 0
                || counters.get("PostgreSQLConnection") != 0 || counters.get("InterserverConnection") != 0)
            status = Status.CLIENT_ACTIVITY_PRESENT;
        else if (counters.get("PendingAsyncInsert") != 0 || counters.get("PartMutation") != 0
                || last.pendingTargetMutations() != 0)
            status = Status.BACKGROUND_WORK_PRESENT;
        else status = Status.OBSERVED_CLEAR;
        return new Report(recovery, status, first, last);
    }

}
