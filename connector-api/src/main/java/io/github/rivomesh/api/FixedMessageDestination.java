package io.github.rivomesh.api;

/** Read-only verification of a dedicated destination that must be empty at the initial cut. */
public interface FixedMessageDestination {
    record Observation(String code, Long earliestOffset, Long latestOffset) {}

    Observation inspectEmpty(ConnectorProvider.Settings target, String brokerIdentity, String destinationIdentity,
                             long deadlineNanos) throws InterruptedException;
}
