package io.github.rivomesh.api;

/** Optional native proof for the last acknowledged commit before a failed apply. */
public interface AnalyticalReceiptVerifier extends AnalyticalTargetProvider {
    record PrecedingCommit(String progress, String nativeIdentitySha256, String eventId) {}

    /** Verify the original native resource and exact commit without publishing or changing state. */
    void verifyPrecedingCommit(Settings settings, PrecedingCommit commit) throws Exception;
}
