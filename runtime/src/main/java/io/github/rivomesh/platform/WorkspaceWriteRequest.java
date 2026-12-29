package io.github.rivomesh.platform;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.Model;

import java.io.IOException;

/** Commands that can transit the cluster. Profile credentials stay on the local endpoint. */
@JsonInclude(JsonInclude.Include.NON_NULL)
record WorkspaceWriteRequest(Kind kind, String reference, int limit, JsonNode input, String requestId) {
    enum Kind { NOTICES, PROFILE, DDL_PROFILE, PAGE, INTENT, SUBMIT, SUBMIT_DDL, DECIDE, EXECUTE_DIRECT, GRID_BIND, GRID_PREVIEW, GRID_SUBMIT }

    boolean grid() { return kind == Kind.GRID_BIND || kind == Kind.GRID_PREVIEW || kind == Kind.GRID_SUBMIT; }

    @Override public String toString() { return "WorkspaceWriteRequest[" + kind + "]"; }

    void validate() {
        if (kind == null) throw invalid();
        boolean submitted = kind == Kind.GRID_SUBMIT || kind == Kind.SUBMIT || kind == Kind.SUBMIT_DDL || kind == Kind.EXECUTE_DIRECT;
        boolean hasBody = grid() || submitted || kind == Kind.DECIDE;
        // Only the internal query-to-owner snapshot carries the full result and per-cell ordinals.
        // Preview and submission still use opaque handles and the original command budget.
        int maxChars = kind == Kind.GRID_BIND ? 1024 * 1024 : 16384;
        if (kind != Kind.PAGE && hasBody != (input != null) || input != null && (!input.isObject() || input.toString().length() > maxChars))
            throw invalid();
        if (submitted && (requestId == null || !requestId.matches("[A-Za-z0-9_-]{8,128}")))
            throw new IllegalArgumentException("REQUEST_ID_REQUIRED");
        if (!submitted && requestId != null) throw invalid();
        if (grid()) { WorkspaceGridProtocol.validate(this); return; }
        switch (kind) {
            case SUBMIT -> WorkspaceWrites.proposalFields(input);
            case SUBMIT_DDL -> WorkspaceWrites.fields(input, "expectedRevision", "expectedProfileRevision");
            case DECIDE -> WorkspaceWrites.fields(input, "expectedVersion", "action");
            case EXECUTE_DIRECT -> WorkspaceWrites.sqlFields(input);
            case PAGE -> history();
            default -> { }
        }
        if (kind == Kind.NOTICES) {
            if (reference != null || limit != 0) throw invalid();
        } else if (kind == Kind.PAGE) {
            if (limit < 1 || limit > 50 || reference == null || !reference.isEmpty() && !WorkspaceWrites.uuid(reference))
                throw invalid();
        } else if (limit != 0 || (submitted ? reference != null : !WorkspaceWrites.uuid(reference))) {
            throw invalid();
        }
    }

    JsonNode run(WorkspaceWrites writes, String connection, AccessControl.Principal principal,
                 ConnectionRegistry.ProbeGuard guard) throws IOException {
        if (grid()) validate();
        guard.check();
        Object result = switch (kind) {
            case GRID_BIND, GRID_PREVIEW, GRID_SUBMIT -> WorkspaceGridProtocol.dispatch(this,writes,connection,principal,guard);
            case PROFILE -> writes.profile(connection, reference, principal);
            case DDL_PROFILE -> writes.ddlProfile(connection, reference, principal);
            case NOTICES -> writes.notifications(principal, connection);
            case PAGE -> writes.page(connection, reference, limit, history(), principal);
            case INTENT -> writes.intent(connection, reference, principal);
            case SUBMIT -> writes.propose(connection, input, principal, requestId, guard);
            case SUBMIT_DDL -> writes.proposeDdl(connection, input, principal, requestId, guard);
            case DECIDE -> writes.decide(connection, reference, input, principal, guard);
            case EXECUTE_DIRECT -> writes.executeDirect(connection, input, principal, requestId, guard);
        };
        return Model.JSON.valueToTree(result);
    }

    private WorkspaceWrites.History history() {
        if (input == null) return WorkspaceWrites.History.ALL;
        WorkspaceWrites.fields(input, "view");
        try {
            return WorkspaceWrites.History.valueOf(input.path("view").asText());
        } catch (IllegalArgumentException failure) {
            throw invalid();
        }
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("WORKSPACE_WRITE_REQUEST_INVALID");
    }
}
