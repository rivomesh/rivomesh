package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.Model;
import io.github.rivomesh.api.WorkspaceExtension.Origin;
import io.github.rivomesh.api.WorkspaceExtension.Value;
import java.io.IOException;
import java.util.List;

/** Private owner protocol. Only a verified query result may create a snapshot. */
final class WorkspaceGridProtocol {
    private WorkspaceGridProtocol() {}
    record Rows(Origin origin, List<List<Value>> originals) {
        @Override public String toString() { return "GridRows[redacted]"; }
    }

    static WorkspaceWriteRequest request(WorkspaceWriteRequest.Kind kind, WorkspaceResultReferences.Scope scope,
                                         JsonNode body, String requestId) {
        var input = Model.JSON.createObjectNode().put("protocol",1);
        input.set("scope",Model.JSON.valueToTree(scope));
        input.set("body",body.deepCopy());
        var operation = new WorkspaceWriteRequest(kind,null,0,input,requestId);
        operation.validate();
        return operation;
    }

    static WorkspaceResultReferences.Scope validate(WorkspaceWriteRequest request) {
        var envelope = request.input();
        WorkspaceWrites.fields(envelope,"protocol","scope","body");
        var body = envelope.path("body");
        if (!envelope.path("protocol").isInt() || envelope.path("protocol").intValue()!=1
                || !body.isObject() || request.limit()!=0 || request.reference()!=null)
            throw new IllegalArgumentException("WORKSPACE_WRITE_REQUEST_INVALID");
        WorkspaceWrites.fields(envelope.path("scope"),"tenant","actor","session","connection","database","revision","authorizationRevision");
        switch (request.kind()) {
            case GRID_BIND -> WorkspaceWrites.fields(body,"origin","originals");
            case GRID_PREVIEW -> WorkspaceWrites.fields(body,"revision","database","role","result","changes");
            case GRID_SUBMIT -> WorkspaceWrites.fields(body,"planId","version","action","reason");
            default -> throw new IllegalArgumentException("WORKSPACE_WRITE_REQUEST_INVALID");
        }
        return Model.JSON.convertValue(envelope.path("scope"), WorkspaceResultReferences.Scope.class);
    }

    static Object dispatch(WorkspaceWriteRequest request, WorkspaceWrites writes, String connection,
                           AccessControl.Principal actor, ConnectionRegistry.ProbeGuard guard) throws IOException {
        var scope = validate(request);
        var planner = writes.gridPlanner(scope,connection,actor);
        var snapshots = writes.gridResults;
        var body = request.input().path("body");
        guard.check();
        return switch (request.kind()) {
            case GRID_BIND -> {
                var rows = Model.JSON.convertValue(body,Rows.class);
                var ticket = snapshots.issue(scope,rows.origin(),rows.originals());
                if (rows.origin().identity()==null) yield ticket;
                var hints = writes.gridRouteHints(scope,actor);
                guard.check();
                yield new WorkspaceResultReferences.Ticket(ticket.result(),ticket.rows(),ticket.expiresAt(),hints);
            }
            case GRID_PREVIEW -> {
                var draft = snapshots.preview(scope,planner,body);
                yield writes.authorizePlan(snapshots,scope,body.path("result").textValue(),draft,actor,true,guard);
            }
            case GRID_SUBMIT -> writes.submitPlan(snapshots,scope,body,request.requestId(),actor,guard);
            default -> throw new IllegalArgumentException("WORKSPACE_WRITE_REQUEST_INVALID");
        };
    }
}
