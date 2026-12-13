package io.github.rivomesh.platform;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.Model;

import java.io.IOException;

/** Commands that can transit the cluster. Profile credentials stay on the local endpoint. */
@JsonInclude(JsonInclude.Include.NON_NULL)
record WorkspaceWriteRequest(Kind kind, String reference, int limit, JsonNode input, String requestId) {
    enum Kind { PROFILE, DDL_PROFILE, PAGE, INTENT, PREVIEW_FILTER, PREVIEW_EDITOR, SUBMIT, SUBMIT_DDL, DECIDE, EXECUTE_DIRECT }

    @Override public String toString() { return "WorkspaceWriteRequest[" + kind + "]"; }

    void validate() {
        if (kind == null) throw invalid();
        boolean submitted = kind == Kind.SUBMIT || kind == Kind.SUBMIT_DDL || kind == Kind.EXECUTE_DIRECT;
        boolean noReference = submitted || kind == Kind.PREVIEW_FILTER || kind == Kind.PREVIEW_EDITOR;
        boolean hasBody = noReference || kind == Kind.DECIDE;
        if (kind != Kind.PAGE && hasBody != (input != null) || input != null && (!input.isObject() || input.toString().length() > 16384))
            throw invalid();
        if (submitted && (requestId == null || !requestId.matches("[A-Za-z0-9_-]{8,128}")))
            throw new IllegalArgumentException("REQUEST_ID_REQUIRED");
        if (!submitted && requestId != null) throw invalid();
        switch (kind) {
            case SUBMIT -> WorkspaceWrites.proposalFields(input);
            case PREVIEW_EDITOR -> WorkspaceWrites.fields(input, "expectedRevision", "expectedProfileRevision", "operation", "rows", "sql");
            case PREVIEW_FILTER -> WorkspaceWrites.fields(input, "expectedRevision", "expectedProfileRevision", "filters", "values");
            case SUBMIT_DDL -> WorkspaceWrites.fields(input, "expectedRevision", "expectedProfileRevision");
            case DECIDE -> WorkspaceWrites.fields(input, "expectedVersion", "action");
            case EXECUTE_DIRECT -> WorkspaceWrites.sqlFields(input);
            case PAGE -> history();
            default -> { }
        }
        if (kind == Kind.PAGE) {
            if (limit < 1 || limit > 50 || reference == null || !reference.isEmpty() && !WorkspaceWrites.uuid(reference))
                throw invalid();
        } else if (limit != 0 || (noReference ? reference != null : !WorkspaceWrites.uuid(reference))) {
            throw invalid();
        }
    }

    JsonNode run(WorkspaceWrites writes, String connection, AccessControl.Principal principal,
                 ConnectionRegistry.ProbeGuard guard) throws IOException {
        guard.check();
        Object result = switch (kind) {
            case PROFILE -> writes.profile(connection, reference, principal);
            case DDL_PROFILE -> writes.ddlProfile(connection, reference, principal);
            case PAGE -> writes.page(connection, reference, limit, history(), principal);
            case INTENT -> writes.intent(connection, reference, principal);
            case PREVIEW_EDITOR -> writes.previewEditor(connection, input, principal, guard);
            case PREVIEW_FILTER -> writes.previewFilter(connection, input, principal, guard);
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
