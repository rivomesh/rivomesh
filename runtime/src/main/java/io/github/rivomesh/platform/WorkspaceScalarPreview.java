package io.github.rivomesh.platform;

import io.github.rivomesh.cdc.NativeSnapshots;
import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.WorkspaceExtension.Action;
import io.github.rivomesh.api.WorkspaceMutation.*;
import java.time.Clock;
import java.util.*;
import static io.github.rivomesh.platform.AccountGrants.Permission.*;

/** The route authorizes the node and binding. Bind a single authorized resource to a server-generated change. */
final class WorkspaceScalarPreview {
    private WorkspaceScalarPreview() {}

    static Set<Path> paths(AccessControl.Principal actor,String id) {
        var allowed=EnumSet.noneOf(Path.class);
        if (WorkspaceWrites.canWriteSql(actor,id,WORKSPACE_WRITE_DIRECT)) allowed.add(Path.DIRECT);
        if (WorkspaceWrites.canWriteSql(actor,id,WORKSPACE_WRITE_SUBMIT)) allowed.add(Path.SUBMIT);
        if (allowed.isEmpty()) throw new SecurityException("FORBIDDEN");
        return Set.copyOf(allowed);
    }

    static WorkspaceExtensions.Scope scope() {
        var actions=Set.of(Action.UPDATE,Action.PUBLISH,Action.OPERATE);
        return new WorkspaceExtensions.Scope(actions,actions,actions,actions,actions,actions,actions);
    }

    static String operation(JsonNode request) {
        if (request.has("offsetChange")) {
            if (!request.path("offsetChange").isBoolean() || !request.path("offsetChange").booleanValue()
                    || request.has("publish") || request.has("member") || request.has("lifecycle"))
                throw new IllegalArgumentException("REQUEST_INVALID");
            return WorkspaceReadAccess.OFFSET;
        }
        if (request.has("publish")) {
            if (!request.path("publish").isBoolean() || !request.path("publish").booleanValue()
                    || request.has("member") || request.has("lifecycle")) throw new IllegalArgumentException("REQUEST_INVALID");
            return WorkspaceReadAccess.PUBLISH;
        }
        if (request.has("lifecycle")) {
            if (request.has("member") || !request.path("lifecycle").isBoolean() || !request.get("lifecycle").booleanValue())
                throw new IllegalArgumentException("REQUEST_INVALID");
            return WorkspaceReadAccess.LIFECYCLE;
        }
        if (!request.has("member")) return WorkspaceReadAccess.REPLACE;
        if (!request.path("member").isBoolean() || !request.get("member").booleanValue())
            throw new IllegalArgumentException("REQUEST_INVALID");
        return WorkspaceReadAccess.MEMBER;
    }

    static Binding bind(Target target, ConnectionRegistry.Definition row, String resource) {
        boolean message=target.action()==Action.PUBLISH || target.action()==Action.OPERATE;
        var ca=message ? row.brokerTrust(ConnectionRegistry.Role.SOURCE) : null;
        return new Binding(target,NativeSnapshots.login(row.endpoint(),row.username(),row.credential()),resource,ca,
                target.action()==Action.OPERATE || message && WorkspaceExtensions.local().publisher(row.product()).usesSourceSettings()
                        ? MessageWorkspace.publicationSettings(row) : null);
    }

    static Map<String,Object> describe(ConnectionRegistry.Definition row, AccessControl.Principal actor,
                                       JsonNode request,WorkspaceScalarChanges changes) throws Exception {
        var paths=paths(actor,row.id());
        var extensions=WorkspaceExtensions.local();
        var tenant=actor.writeScope==null?WorkspaceReadAccess.PLATFORM:actor.writeScope.tenant();
        String operation=operation(request);
        boolean offset=WorkspaceReadAccess.OFFSET.equals(operation);
        boolean publish=WorkspaceReadAccess.PUBLISH.equals(operation);
        if (row.archivedAt()!=null || !WorkspaceReadAccess.operations(row).contains(operation)
                || !(offset ? extensions.groupOffset(row.product()) : publish ? extensions.publication(row.product()) : extensions.scalarReplacement(row.product()))) throw new SecurityException("FORBIDDEN");
        if (request.size()!=(operation.equals(WorkspaceReadAccess.REPLACE) ? 4 : 5) || !request.path("original").isTextual() || !request.path("replacement").isTextual())
            throw new IllegalArgumentException("REQUEST_INVALID");
        String resource=WorkspaceBatchPreview.text(request,"resource");
        var scope=scope();
        var target=new Target(tenant,actor.id,actor.authorizationRevision,row.id(),row.revision(),
                row.product(),extensions.changeResourceHandle(row.product(),resource),WorkspaceReadAccess.version(row,tenant),
                operation,offset ? Action.OPERATE : publish ? Action.PUBLISH : Action.UPDATE);
        var binding=bind(target,row,resource);
        var clock=Clock.systemUTC();
        var preview=new WorkspaceMutationPlans(extensions,clock).previewReplacement(binding,
                request.get("original").textValue(),request.get("replacement").textValue(),
                scope,paths,clock.instant().plusSeconds(600));
        if (changes!=null) {
            changes.remember(preview,actor,resource);
            return Map.of("id",preview.plan().id(),"expiresAt",preview.plan().expiresAt().toString(),
                    "preview",preview.plan().preview(),"paths",preview.paths(),"semantics",preview.plan().semantics());
        }
        return Map.of("preview",preview.plan().preview(),"paths",preview.paths(),"semantics",preview.plan().semantics());
    }
}
