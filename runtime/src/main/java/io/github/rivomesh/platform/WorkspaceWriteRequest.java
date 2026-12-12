package io.github.rivomesh.platform;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.Model;

import java.io.IOException;

/** Commands that can transit the cluster. Profile credentials stay on the local endpoint. */
@JsonInclude(JsonInclude.Include.NON_NULL)
record WorkspaceWriteRequest(Kind kind, String reference, int limit, JsonNode input, String requestId) {
    enum Kind { PROFILE, DDL_PROFILE, PAGE, INTENT, SUBMIT, SUBMIT_DDL, DECIDE }

    void validate() {
        if (kind == null) throw invalid();
        boolean submitted = kind == Kind.SUBMIT || kind == Kind.SUBMIT_DDL;
        boolean hasBody = submitted || kind == Kind.DECIDE;
        if (hasBody != (input != null) || hasBody && (!input.isObject() || input.toString().length() > 16384))
            throw invalid();
        if (submitted && (requestId == null || !requestId.matches("[A-Za-z0-9_-]{8,128}")))
            throw new IllegalArgumentException("REQUEST_ID_REQUIRED");
        if (!submitted && requestId != null) throw invalid();
        switch (kind) {
            case SUBMIT -> WorkspaceWrites.fields(input, "expectedRevision", "expectedProfileRevision", "operation",
                    "key", "values", "expected");
            case SUBMIT_DDL -> WorkspaceWrites.fields(input, "expectedRevision", "expectedProfileRevision");
            case DECIDE -> WorkspaceWrites.fields(input, "expectedVersion", "action");
            default -> { }
        }
        if (kind == Kind.PAGE) {
            if (limit < 1 || limit > 50 || reference == null || !reference.isEmpty() && !WorkspaceWrites.uuid(reference))
                throw invalid();
        } else if (limit != 0 || (submitted ? reference != null : !WorkspaceWrites.uuid(reference))) {
            throw invalid();
        }
    }

    JsonNode run(WorkspaceWrites writes, String connection, AccessControl.Principal principal,
                 ConnectionRegistry.ProbeGuard guard) throws IOException {
        guard.check();
        Object result = switch (kind) {
            case PROFILE -> writes.profile(connection, reference, principal);
            case DDL_PROFILE -> writes.ddlProfile(connection, reference, principal);
            case PAGE -> writes.page(connection, reference, limit, principal);
            case INTENT -> writes.intent(connection, reference, principal);
            case SUBMIT -> writes.propose(connection, input, principal, requestId, guard);
            case SUBMIT_DDL -> writes.proposeDdl(connection, input, principal, requestId, guard);
            case DECIDE -> writes.decide(connection, reference, input, principal, guard);
        };
        return Model.JSON.valueToTree(result);
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("WORKSPACE_WRITE_REQUEST_INVALID");
    }
}
