package io.github.rivomesh.platform;

import io.github.rivomesh.SourceCaptureRecovery;

import io.github.rivomesh.recovery.FailureEvidence;

/** Explicit administrator approval of a reviewed source exclusion. */
public final class CaptureExclusionRequest {
    public String boundaryHash, archiveSha256, planHash, reason;
    @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
    public String scope, resumeCsn;
    public boolean acceptDataLoss;

    SourceCaptureRecovery.Scope nativeScope() { return SourceCaptureRecovery.scope(scope); }

    void validate() {
        var nativeScope = nativeScope();
        boolean scopeValid = nativeScope != null ? boundaryHash == null && archiveSha256 == null
                : scope == null && FailureEvidence.hash(boundaryHash) && FailureEvidence.hash(archiveSha256);
        if (!acceptDataLoss || !scopeValid
                || resumeCsn != null && (nativeScope == null || !nativeScope.acceptsResumePosition(resumeCsn))
                || !FailureEvidence.hash(planHash) || reason == null
                || reason.trim().length() < 8 || reason.length() > 1000)
            throw new IllegalArgumentException("CAPTURE_EXCLUSION_APPROVAL_REQUIRED");
    }
}
