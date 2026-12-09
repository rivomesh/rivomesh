package io.github.rivomesh.api;

import java.util.Map;

/** A source failure may attach bounded, non-sensitive protocol metadata to Worker diagnostics. */
public interface SourceDiagnostic {
    String contextKey();
    Map<String, String> contextFields();

    /** Published records and scalars whose public projection is scoped by the diagnostic catalog. */
    interface Evidence {
        String contextKey();
        Object contextValue();

        default String sourceObject() { return null; }

        /** A public code whose meaning comes from this error rather than a lower-level cause. */
        default String failureCode() { return null; }
    }
}
