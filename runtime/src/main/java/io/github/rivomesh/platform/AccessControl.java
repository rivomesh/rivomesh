package io.github.rivomesh.platform;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;

import static io.github.rivomesh.platform.AccountGrants.Permission.*;
import static io.github.rivomesh.platform.AccountGrants.ResourceScope;

/** Immutable credential snapshot. Only fixed-length digests are retained by the HTTP server. */
final class AccessControl {
    static final class Principal {
        final String id,authorizationRevision;final PlatformConfig.Role role;final Set<String> taskIds,nodeIds;
        private final ResourceScope control;
        private final ResourceScope readable;
        final ResourceScope readableConnections;
        final AccountGrants.Effective grants;
        final String displayName;
        Principal(String id,PlatformConfig.Role role){this(id,role,null);}
        Principal(String id,PlatformConfig.Role role,Collection<String> taskIds){this(id,role,taskIds,null);}
        Principal(String id,PlatformConfig.Role role,Collection<String> taskIds,String revision){this(id,role,taskIds,revision,null);}
        Principal(String id, PlatformConfig.Role role, Collection<String> taskIds, String revision, Collection<String> nodeIds) {
            this(id, role.effective(), taskIds, revision, nodeIds, new AccountGrants.Effective(List.of()), id);
        }
        Principal(String id, PlatformConfig.Role role, Collection<String> taskIds, String revision,
                  Collection<String> nodeIds, AccountGrants.Effective grants, String displayName) {
            this.id = id;
            this.role = role;
            this.grants = grants;
            readableConnections = grants.scope(WORKSPACE_READ);
            this.displayName = displayName;
            authorizationRevision = revision;
            this.nodeIds = nodeIds == null ? null : Set.copyOf(nodeIds);
            var legacyRead = role.readsTasks() ? scope(taskIds, true) : ResourceScope.EMPTY;
            var legacyControl = administers() || role == PlatformConfig.Role.OPERATOR
                    ? legacyRead : ResourceScope.EMPTY;
            control = legacyControl.union(grants.scope(TASK_CONTROL));
            readable = legacyRead.union(control).union(grants.scope(TASK_READ));
            this.taskIds = readable.all() || !readable.available() && !managedNavigation()
                    ? null : readable.ids();
        }
        private Principal(Principal prior, ResourceScope owned) {
            id = prior.id;
            authorizationRevision = prior.authorizationRevision;
            role = prior.role;
            grants = prior.grants;
            readableConnections = prior.readableConnections;
            displayName = prior.displayName;
            nodeIds = prior.nodeIds;
            control = prior.control.union(owned);
            readable = prior.readable.union(owned);
            taskIds = readable.all() ? null : readable.ids();
        }
        Principal withOwnedTasks(Collection<String> ids) {
            return ids.isEmpty() ? this : new Principal(this, ResourceScope.selected(ids));
        }
        private static ResourceScope scope(Collection<String> ids, boolean defaultAll) {
            if (ids != null) return ResourceScope.selected(ids);
            return defaultAll ? ResourceScope.ALL : ResourceScope.EMPTY;
        }
        boolean node(String id){return nodeIds==null||nodeIds.contains(id);}
        boolean task(String id){return readable.contains(id);}
        boolean scoped(){return taskIds!=null||nodeIds!=null;}
        boolean auditOnly(){return role==PlatformConfig.Role.AUDITOR;}
        boolean audits(){return administers()||auditOnly()||nodeIds==null&&grants.allows(AUDIT_READ);}
        boolean readsAuditDetails() {
            return administers() || audits() && nodeIds == null && grants.allows(AUDIT_DETAIL_READ);
        }
        boolean managedNavigation(){return role==PlatformConfig.Role.MEMBER
                || auditOnly() && !grants.empty();}
        boolean operates(){return role==PlatformConfig.Role.OPERATOR||control.available();}
        boolean operatesTask(String id){return control.contains(id);}
        boolean readsTasks(){return role.readsTasks() || readable.available();}
        boolean readsWorkspace(){return grants.allows(WORKSPACE_READ);}
        ResourceScope workspaceWriteScope() {
            return grants.scope(WORKSPACE_WRITE_SUBMIT).union(grants.scope(WORKSPACE_WRITE_APPROVE))
                    .union(grants.scope(WORKSPACE_WRITE_EXECUTE));
        }
        boolean readsNodes(){return administers()||grants.allows(NODE_READ)||grants.allows(NODE_RUNTIME_MANAGE);}
        boolean readsNode(String id){return node(id)&&(administers()||grants.scope(NODE_READ).contains(id)
                ||grants.scope(NODE_RUNTIME_MANAGE).contains(id));}
        boolean managesNodeRuntime(String id){return node(id)&&(administers()||grants.scope(NODE_RUNTIME_MANAGE).contains(id));}
        boolean administers(){return role==PlatformConfig.Role.ADMIN;}
        boolean managesAccountMemberships(){return administers()
                || nodeIds == null && grants.allows(ACCOUNT_MEMBERSHIP_MANAGE);}
        boolean testsConnection(String id) {
            return administers() || grants.scope(CONNECTION_TEST).contains(id);
        }

        boolean managesSessionPolicy() {
            return administers() || nodeIds == null && grants.allows(SESSION_POLICY_MANAGE);
        }
        boolean revokesBrowserSessions() {
            return administers() || nodeIds == null && grants.allows(SESSION_REVOKE_ALL);
        }
        Map<String,Object> view() {
            var result = new LinkedHashMap<String,Object>();
            result.put("id", id);
            result.put("role", role.name());
            result.put("displayName", displayName);
            if (managedNavigation()) result.put("managedNavigation", true);
            result.put("taskScope", taskIds == null ? null : taskIds.stream().sorted().toList());
            result.put("nodeScope", nodeIds == null ? null : new ArrayList<>(nodeIds));
            if ((!grants.empty() || managedNavigation()) && !control.all()) result.put("taskControlIds", control.ids().stream().sorted().toList());
            var permissions = new ArrayList<String>();
            if (readsTasks()) permissions.add("TASK_READ");
            if (readsWorkspace()) permissions.add("WORKSPACE_READ");
            if (grants.allows(CONNECTION_READ) || grants.allows(CONNECTION_CONTROL)) permissions.add("CONNECTION_READ");
            if (grants.allows(CONNECTION_CREATE)) permissions.add("CONNECTION_CREATE");
            if (readsNodes()) permissions.add("NODE_READ");
            var settings = grants.scope(NODE_RUNTIME_MANAGE);
            if (settings.available()) {
                permissions.add("NODE_RUNTIME_MANAGE");
                result.put("nodeRuntimeScope", settings.all() ? null : settings.ids().stream().sorted().toList());
            }
            if (grants.allows(GUIDE_READ)) permissions.add("GUIDE_READ");
            if (grants.allows(CONNECTORS_READ)) permissions.add("CONNECTORS_READ");
            if (operates()) permissions.add("TASK_CONTROL");
            if (audits()) permissions.add("AUDIT_READ");
            if (readsAuditDetails()) permissions.add("AUDIT_DETAIL_READ");
            if (!administers() && managesAccountMemberships()) permissions.add("ACCOUNT_MEMBERSHIP_MANAGE");
            if (!administers() && managesSessionPolicy()) permissions.add("SESSION_POLICY_MANAGE");
            if (!administers() && revokesBrowserSessions()) permissions.add("SESSION_REVOKE_ALL");
            if (administers()) permissions.addAll(List.of("TASK_CREATE", "TASK_CONFIG", "ACCOUNT_ADMIN"));
            result.put("permissions", permissions);
            return result;
        }
    }
    private final Map<Principal,byte[]> credentials=new LinkedHashMap<>();
    AccessControl(PlatformConfig config){config.validateAccess();if(config.authToken!=null)credentials.put(new Principal("legacy-admin",PlatformConfig.Role.ADMIN),digest(config.authToken));for(PlatformConfig.User user:config.users)credentials.put(new Principal(user.id,user.role,user.taskIds),digest(user.token));}
    private static byte[] digest(String value){try{return MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8));}catch(java.security.NoSuchAlgorithmException impossible){throw new IllegalStateException(impossible);}}
    Principal authenticate(String authorization){
        if(authorization==null||!authorization.startsWith("Bearer ")||authorization.length()>4103)return null;byte[] requested=digest(authorization.substring(7));Principal matched=null;
        for(Map.Entry<Principal,byte[]> credential:credentials.entrySet())if(MessageDigest.isEqual(credential.getValue(),requested))matched=credential.getKey();return matched;
    }
}
