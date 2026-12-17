package io.github.rivomesh.platform;

import java.util.Collection;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** A bounded summary of committed authorization changes, derived from the stored policy. */
final class AuditAuthorizationChange {
    private static final int ID_SAMPLE = 3;
    private static final int PERMISSION_SAMPLE = 4;

    private AuditAuthorizationChange() {}

    static Map<String,Object> between(AccountDirectory.State previous, AccountDirectory.State current,
                                      String action, String subject) {
        if (subject == null) return Map.of();
        var change = new LinkedHashMap<String,Object>();
        switch (action) {
            case TenantDirectory.SAVE, TenantDirectory.SETTINGS -> {
                var before = previous.tenants.get(subject);
                var after = current.tenants.get(subject);
                change.put("source","TENANT");
                change.put("tenantId",subject);
                valueChange(change,"tenantStatus",before == null ? null : before.status().name(),after.status().name());
                valueChange(change,"loginMethods",before == null ? null : before.loginMethods().toString(),
                        after.loginMethods().toString());
                difference(change,"tenantRoles",tenantRoles(before),tenantRoles(after));
                difference(change,"tenantPermissions",tenantPermissions(before),tenantPermissions(after));
            }
            case "SYSTEM_MEMBERS_SAVE" -> {
                change.put("source","SYSTEM_ROLE");
                change.put("roleName",subject);
                difference(change,"members",AccountDirectory.systemMembers(previous,subject),AccountDirectory.systemMembers(current,subject));
            }
            case "ROLE_SAVE", "ROLE_DELETE" -> {
                var before = previous.roles.get(subject);
                var after = current.roles.get(subject);
                change.put("source", "ROLE");
                change.put("roleName", (after == null ? before : after).name());
                grants(change, before == null ? List.of() : before.grants(), after == null ? List.of() : after.grants());
                difference(change, "members", before == null ? List.of() : before.members(),
                        after == null ? List.of() : after.members());
            }
            case "DIRECT_GRANTS_SAVE" -> {
                change.put("source", "DIRECT");
                grants(change, previous.users.get(subject).grants, current.users.get(subject).grants);
            }
            case "MEMBERSHIPS_SAVE", "CREATE", "DELETE", "UPDATE" -> {
                change.put("source", "ACCOUNT");
                difference(change, "roles", memberships(previous, subject), memberships(current, subject));
                var before = previous.users.get(subject);
                var after = current.users.get(subject);
                accountScope(change, before, after);
                if (current.formatVersion==AccountDirectory.TENANT_FORMAT) {
                    var prior = new AccountGrants.Effective(before==null?List.of():AccountDirectory.grants(previous.roles,before));
                    var next = new AccountGrants.Effective(AccountDirectory.grants(current.roles,after));
                    var permissions = java.util.Arrays.stream(AccountGrants.Permission.values())
                            .filter(p -> !prior.scope(p).equals(next.scope(p))).map(Enum::name).toList();
                    if (!permissions.isEmpty()) change.put("permissions",permissions);
                } else if ("DELETE".equals(action)) grants(change, before.grants, after.grants);
            }
            default -> { return Map.of(); }
        }
        return change.size() == 1 ? Map.of() : change;
    }

    private static Collection<String> tenantPermissions(TenantDirectory.Tenant tenant) {
        if (tenant == null) return List.of();
        var pairs = new java.util.HashSet<String>();
        tenant.selectedGrants().forEach((user, grants) -> grants.forEach(grant ->
                grant.resourceIds().forEach(resource -> pairs.add("selected/" + user + "/" + grant.permission().name()
                        + "/" + AuditStore.hash(resource)))));
        tenant.roleScopes().forEach((role, scope) -> {
            scope.files().forEach(file -> pairs.add(role + "/file/" + file));
            scope.grants().forEach(grant -> grant.resourceIds().forEach(resource ->
                    pairs.add(role + "/selected/" + grant.permission() + "/" + AuditStore.hash(resource))));
        });
        tenant.customRoles().forEach((role, permissions) ->
                permissions.forEach(permission -> pairs.add(role + "/" + permission.name())));
        return pairs;
    }

    private static Collection<String> tenantRoles(TenantDirectory.Tenant tenant) {
        if (tenant == null) return List.of();
        var pairs = new java.util.HashSet<String>();
        tenant.members().forEach((id, roles) -> roles.forEach(role -> pairs.add(id + "/" + role)));
        return pairs;
    }

    private static List<String> memberships(AccountDirectory.State state, String account) {
        return state.roles.entrySet().stream().filter(entry -> entry.getValue().members().contains(account))
                .map(Map.Entry::getKey).sorted().toList();
    }

    private static void accountScope(Map<String,Object> change, AccountDirectory.User before, AccountDirectory.User after) {
        if (after != null && !after.systemRoles.isEmpty() || before != null && !before.systemRoles.isEmpty())
            valueChange(change,"systemRoles",before==null?null:before.assignedRoles(),after==null?null:after.assignedRoles());
        else valueChange(change, "systemRole", before == null ? null : before.role.effective().name(), after.role.effective().name());
        valueChange(change, "enabled", before == null ? null : before.enabled && !before.deleted, after.enabled && !after.deleted);
        valueChange(change, "taskScope", before == null ? null : taskScope(before), taskScope(after));
        valueChange(change, "nodeScope", before == null ? null : accountScope(before.nodeIds), accountScope(after.nodeIds));
    }

    private static void valueChange(Map<String,Object> change, String field, Object before, Object after) {
        if (Objects.equals(before, after)) return;
        var values = new LinkedHashMap<String,Object>();
        if (before != null) values.put("before", before);
        values.put("after", after);
        change.put(field, values);
    }

    private static Map<String,Object> taskScope(AccountDirectory.User user) {
        return user.role.effective().readsTasks() ? accountScope(user.taskIds) : Map.of("scope", "NONE");
    }

    private static Map<String,Object> accountScope(Collection<String> ids) {
        return ids == null ? Map.of("scope", "ALL") : Map.of("scope", "SELECTED", "resources", sample(ids));
    }

    private static void grants(Map<String,Object> change, List<AccountGrants.Grant> from, List<AccountGrants.Grant> to) {
        var prior = byPermission(from);
        var next = byPermission(to);
        var details = new LinkedHashMap<String,Object>();
        var changed = new java.util.ArrayList<String>();
        for (var permission : AccountGrants.Permission.values()) {
            var before = prior.get(permission);
            var after = next.get(permission);
            if (Objects.equals(before, after)) continue;
            changed.add(permission.name());
            if (details.size() < PERMISSION_SAMPLE)
                details.put(permission.name(), Map.of("before", scope(before), "after", scope(after)));
        }
        if (changed.isEmpty()) return;
        change.put("permissions", changed);
        change.put("grantScopes", details);
    }

    private static Map<AccountGrants.Permission,AccountGrants.Grant> byPermission(List<AccountGrants.Grant> grants) {
        var scopes = new EnumMap<AccountGrants.Permission,AccountGrants.Grant>(AccountGrants.Permission.class);
        grants.forEach(grant -> scopes.put(grant.permission(), grant));
        return scopes;
    }

    private static Map<String,Object> scope(AccountGrants.Grant grant) {
        if (grant == null) return Map.of("scope", "NONE");
        return grant.scope() == AccountGrants.Scope.ALL ? Map.of("scope", "ALL")
                : Map.of("scope", "SELECTED", "resources", sample(grant.resourceIds()));
    }

    private static Map<String,Object> sample(Collection<String> ids) {
        var values = ids.stream().sorted().toList();
        return Map.of("count", values.size(), "ids", values.stream().limit(ID_SAMPLE).toList(),
                "fingerprint", AuditStore.hash(String.join("\n", values)));
    }

    private static void difference(Map<String,Object> change, String field, Collection<String> from,
                                   Collection<String> to) {
        var removed = from.stream().filter(id -> !to.contains(id)).toList();
        var added = to.stream().filter(id -> !from.contains(id)).toList();
        if (!removed.isEmpty() || !added.isEmpty())
            change.put(field, Map.of("added", sample(added), "removed", sample(removed)));
    }
}
