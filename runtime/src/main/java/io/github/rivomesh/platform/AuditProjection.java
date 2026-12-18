package io.github.rivomesh.platform;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Read-only projection of the original chain. Never infer ownership from the actor or a bare subject ID. */
record AuditProjection(String tenant, TenantOwnership owners, String revision, Anchor anchor, Set<String> nodes) {
    record Anchor(String identity,long version,String revision) {}
    // Expire scoped cursors on restart. Raw offsets would expose other tenants' activity.
    private static final ControlCipher CURSOR = new ControlCipher(
            java.util.Base64.getEncoder().encodeToString(new java.security.SecureRandom().generateSeed(32)), "audit", "pagination");

    static AuditProjection authorize(AccountDirectory.State state, AccessControl.Principal actor,
                                     TenantDirectory.Login login, String tenant, String revision) {
        if (state == null || actor == null || !actor.tenantMode || actor.authorizationRevision == null
                || !state.tenants.containsKey(TenantOwnership.DEFAULT)) throw new SecurityException("FORBIDDEN");
        AccountDirectory.current(state,actor);
        var user = state.users.get(actor.id);
        if (user == null || !user.enabled || user.deleted || user.role.effective() != actor.role
                && !(tenant != null && actor.role == PlatformConfig.Role.MEMBER
                    && (user.role == PlatformConfig.Role.ADMIN || user.role == PlatformConfig.Role.AUDITOR)))
            throw new SecurityException("FORBIDDEN");
        if (tenant == null) {
            if (!actor.administers() && !(actor.auditOnly() && state.formatVersion == AccountDirectory.TENANT_FORMAT)) throw new SecurityException("FORBIDDEN");
        } else {
            var member = TenantDirectory.membership(state,actor.id,login,tenant);
            if (actor.administers() || member == null) throw new SecurityException("FORBIDDEN");
            if (!AccountDirectory.tenantRevision(state,tenant,actor.id,login).equals(revision))
                throw new TaskService.Conflict("AUTHORIZATION_CHANGED");
            if (!member.permissions().contains(AccountGrants.Permission.AUDIT_READ)) throw new SecurityException("FORBIDDEN");
        }
        return new AuditProjection(tenant,new TenantOwnership(state.tenantOwners),actor.id+"~"+login+"~"+state.revision,
                new Anchor(state.identity,state.version,state.revision),user.nodeIds == null ? null : Set.copyOf(user.nodeIds));
    }

    String open(String identity,String before) {
        try { return CURSOR.open(identity+"~"+tenant+"~"+revision,before); }
        catch (TaskService.Conflict expired) { throw new TaskService.Conflict("AUDIT_HISTORY_CHANGED"); }
    }

    String seal(String identity,String next) {
        return CURSOR.seal(identity+"~"+tenant+"~"+revision,next);
    }

    private static final List<String> SUMMARY = List.of("id","at","kind","action","actorId","actorRole",
            "status","code","httpStatus","correlation","nodeId");

    static boolean platformCandidate(String kind, String action) {
        if ("ACCOUNT_COMMITTED".equals(kind)) return true;
        if ("HTTP_END".equals(kind) && action != null) {
            return action.endsWith("_PLATFORM_TENANTS") || action.endsWith("_SESSION_POLICY")
                    || action.endsWith("_SESSION_REVOCATION") || action.endsWith("_OIDC_SETTINGS");
        }
        return false;
    }

    boolean includes(Map<String,Object> event) {
        if (nodes != null) {
            var node = event.get("nodeId");
            var origin = event.get("originNodeId");
            if (node == null && origin == null || node != null && !nodes.contains(node)
                    || origin != null && !nodes.contains(origin)) return false;
        }
        String kind = Objects.toString(event.get("kind"), "");
        String action = Objects.toString(event.get("action"), "");
        String subject = Objects.toString(event.get("subjectId"), "");
        if ("ACCOUNT_COMMITTED".equals(kind)) {
            if (action.startsWith("ACCOUNT_BIND_")) {
                for (var type : TenantOwnership.Kind.values())
                    if (action.equals("ACCOUNT_BIND_" + type)) return owners.owns(tenant,type,subject);
                return false;
            }
            if (tenant == null) return true;
            return ("ACCOUNT_TENANT_SAVE".equals(action) || "ACCOUNT_TENANT_SETTINGS".equals(action))
                    && tenant.equals(subject);
        }
        if (tenant == null) return platformCandidate(kind,action);
        if (kind.startsWith("WORKSPACE_WRITE_") || kind.startsWith("CONNECTION_QUERY_"))
            return owners.owns(tenant,TenantOwnership.Kind.CONNECTION,subject);
        if ("HTTP_END".equals(kind) && action.equals("EXECUTE_NATIVE_SQL") && event.get("sql") != null)
            return owners.owns(tenant,TenantOwnership.Kind.CONNECTION,subject);
        // Unauthenticated and denied requests may carry arbitrary IDs.
        if (kind.startsWith("HTTP_")) {
            if (!"HTTP_END".equals(kind) || !(event.get("httpStatus") instanceof Number status)
                    || status.intValue() < 200 || status.intValue() >= 300) return false;
            if (action.endsWith("_MANAGED_FILE")) return owners.owns(tenant,TenantOwnership.Kind.FILE,subject);
            if (action.contains("_TENANT_CONNECTION_") || action.equals("CREATE_TENANT_CONNECTION")
                    || action.endsWith("_CONNECTION_REGISTRY") || action.endsWith("_CONNECTION_CATALOG")
                    || action.equals("POST_CONNECTION_ARCHIVE") || action.equals("POST_CONNECTION_RESTORE"))
                return owners.owns(tenant,TenantOwnership.Kind.CONNECTION,subject);
        }
        return owners.owns(tenant,TenantOwnership.Kind.TASK,Objects.toString(event.get("taskId"), ""));
    }

    Map<String,Object> summary(Map<String,Object> event) {
        var row = new LinkedHashMap<String,Object>();
        for (String key : SUMMARY) if (event.get(key) != null) row.put(key,event.get(key));
        if (tenant != null) {
            row.put("tenantId",tenant);
            if (event.get("sql") != null) {
                row.put("sql", event.get("sql"));
                if (event.get("originNodeId") != null && event.get("originStoreId") != null)
                    row.put("detailSequence",event.get("sequence"));
            }
        }
        if ("ACCOUNT_COMMITTED".equals(event.get("kind")) || event.get("taskId") == null)
            row.put("subjectId",event.get("subjectId"));
        else row.put("taskId",event.get("taskId"));
        return row;
    }
}
