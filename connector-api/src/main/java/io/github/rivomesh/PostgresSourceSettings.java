package io.github.rivomesh;

/** Host binding for sources implementing the PostgreSQL CDC profile. */
public record PostgresSourceSettings(String clusterId, String database, String username, String password,
                                     String expectedVersion, boolean singlePrimary, Options options) {
    @Override public String toString() { return "PostgreSQL source " + clusterId; }

    public record Options(String url, String publication, String slotPrefix, boolean failoverSlot,
                          boolean captureSecondaryIndexes, boolean commonCutValidation,
                          String startLsn, String startSlot, String startSystemId, String startTimeline) {}
}
