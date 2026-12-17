package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;

import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

final class AccountGrants {
    static final int MAX_GRANTS = 32;
    static final int MAX_ROLES = 64 + AccountDirectory.MAX_WORKSPACE_ROLES + AccountDirectory.MAX_TASK_ROLES;

    enum Permission {
        TASK_READ("[A-Za-z0-9][A-Za-z0-9._-]{0,127}"),
        TASK_CONTROL("[A-Za-z0-9][A-Za-z0-9._-]{0,127}"),
        TASK_CREATE(null),
        CONNECTION_CREATE(null),
        CONNECTION_USE("[a-z0-9][a-z0-9._-]{0,63}"),
        CONNECTION_TEST("[a-z0-9][a-z0-9._-]{0,63}"),
        CONNECTION_CONFIGURE("[a-z0-9][a-z0-9._-]{0,63}"),
        CONNECTION_CONTROL("[a-z0-9][a-z0-9._-]{0,63}"),
        CONNECTION_CREDENTIAL_ROTATE("[a-z0-9][a-z0-9._-]{0,63}"),
        CONNECTION_ARCHIVE("[a-z0-9][a-z0-9._-]{0,63}"),
        WORKSPACE_READ("[a-z0-9][a-z0-9._-]{0,63}"),
        WORKSPACE_WRITE_SUBMIT("[a-z0-9][a-z0-9._-]{0,63}"),
        WORKSPACE_WRITE_APPROVE("[a-z0-9][a-z0-9._-]{0,63}"),
        WORKSPACE_WRITE_DIRECT("[a-z0-9][a-z0-9._-]{0,63}"),
        // Preserved for stored account and role records. Submitting a change now also grants its execution.
        WORKSPACE_WRITE_EXECUTE("[a-z0-9][a-z0-9._-]{0,63}"),
        CONNECTION_READ("[a-z0-9][a-z0-9._-]{0,63}"),
        NODE_READ("[A-Za-z0-9][A-Za-z0-9._-]{0,63}"),
        NODE_RUNTIME_MANAGE("[A-Za-z0-9][A-Za-z0-9._-]{0,63}"),
        ACCOUNT_MEMBERSHIP_MANAGE("[A-Za-z0-9][A-Za-z0-9._-]{0,63}"),
        SESSION_POLICY_MANAGE(null),
        SESSION_REVOKE_ALL(null),
        AUDIT_READ(null),
        AUDIT_DETAIL_READ(null),
        CONNECTORS_READ(null),
        GUIDE_READ(null);

        private final String resourceIdPattern;

        Permission(String resourceIdPattern) {
            this.resourceIdPattern = resourceIdPattern;
        }

        boolean scoped() { return resourceIdPattern != null; }
        boolean active() { return this != WORKSPACE_WRITE_EXECUTE; }
    }

    enum Scope { ALL, SELECTED }

    record Grant(Permission permission, Scope scope, List<String> resourceIds) {
        Grant {
            if (permission == null || scope == null || resourceIds == null || resourceIds.size() > 200
                    || scope == Scope.ALL && !resourceIds.isEmpty()
                    || scope == Scope.SELECTED && (!permission.scoped() || resourceIds.isEmpty()
                    || resourceIds.stream().anyMatch(id -> id == null || !id.matches(permission.resourceIdPattern)))
                    || resourceIds.size() != new HashSet<>(resourceIds).size()) throw invalid();
            resourceIds = resourceIds.stream().sorted().toList();
        }
    }

    record Role(String name, List<Grant> grants, List<String> members) {
        Role {
            if (name == null || !name.equals(name.strip()) || !validName(name)
                    || members == null || members.size() > AccountDirectory.MAX_USERS
                    || members.stream().anyMatch(id -> !AccountDirectory.id(id))
                    || members.size() != new HashSet<>(members).size()) throw invalid();
            grants = validated(grants);
            members = members.stream().sorted().toList();
        }

        Role without(String accountId) {
            return new Role(name, grants, members.stream().filter(id -> !id.equals(accountId)).toList());
        }

        Role withMember(String accountId, boolean included) {
            if (included == members.contains(accountId)) return this;
            if (!included) return without(accountId);
            var updated = new ArrayList<>(members);
            updated.add(accountId);
            return new Role(name, grants, updated);
        }
    }

    record ResourceScope(boolean all, Set<String> ids) {
        static final ResourceScope EMPTY = new ResourceScope(false, Set.of());
        static final ResourceScope ALL = new ResourceScope(true, Set.of());

        ResourceScope {
            ids = Set.copyOf(ids);
        }

        static ResourceScope selected(Collection<String> ids) {
            return new ResourceScope(false, Set.copyOf(ids));
        }

        ResourceScope intersect(ResourceScope other) {
            if (all) return other;
            if (other.all) return this;
            var common = new HashSet<>(ids);
            common.retainAll(other.ids);
            return selected(common);
        }

        ResourceScope union(ResourceScope other) {
            if (all || other.all) return ALL;
            var combined = new HashSet<>(ids);
            combined.addAll(other.ids);
            return selected(combined);
        }

        boolean contains(String id) { return all || ids.contains(id); }
        boolean available() { return all || !ids.isEmpty(); }
    }

    static final class Effective {
        private final Map<Permission, ResourceScope> grants = new EnumMap<>(Permission.class);

        static Effective workspaceWrites(TenantDirectory.ConnectionAccess access) {
            var effective = new Effective(List.of());
            for (var permission : WorkspaceWrites.WRITE_PERMISSIONS) {
                var scope = access.queryScope(permission);
                if (scope.available()) effective.grants.put(permission,scope);
            }
            return effective;
        }

        Effective(Collection<Grant> source) {
            for (var grant : source) {
                if (!grant.permission().active()) continue;
                var scope = grant.scope() == Scope.ALL ? ResourceScope.ALL : ResourceScope.selected(grant.resourceIds());
                grants.merge(grant.permission(), scope, ResourceScope::union);
            }
        }

        ResourceScope scope(Permission permission) { return grants.getOrDefault(permission, ResourceScope.EMPTY); }
        boolean allows(Permission permission) { return grants.containsKey(permission); }
        boolean empty() { return grants.isEmpty(); }
    }

    static List<Grant> active(Collection<Grant> grants) {
        return grants.stream().filter(grant -> grant.permission().active()).toList();
    }

    static List<Grant> validated(List<Grant> grants) {
        if (grants == null || grants.size() > MAX_GRANTS || grants.stream().anyMatch(java.util.Objects::isNull)
                || grants.size() != grants.stream().map(Grant::permission).distinct().count()) throw invalid();
        return List.copyOf(grants);
    }

    static List<Grant> parse(JsonNode input) {
        if (!input.isArray() || input.size() > MAX_GRANTS) throw invalid();
        var grants = new ArrayList<Grant>(input.size());
        for (var row : input) {
            if (!row.isObject() || row.size() != 3 || !row.path("permission").isTextual()
                    || !row.path("scope").isTextual()) throw invalid();
            Permission permission;
            Scope scope;
            try {
                permission = Permission.valueOf(row.path("permission").textValue());
                scope = Scope.valueOf(row.path("scope").textValue());
            } catch (IllegalArgumentException invalidEnum) {
                throw invalid();
            }
            grants.add(new Grant(permission, scope, strings(row.path("resourceIds"), 200)));
        }
        return active(validated(grants));
    }

    static List<String> strings(JsonNode input, int max) {
        if (!input.isArray() || input.size() > max) throw invalid();
        var values = new ArrayList<String>(input.size());
        for (var item : input) {
            if (!item.isTextual()) throw invalid();
            values.add(item.textValue());
        }
        return values;
    }

    static boolean validName(String name) {
        return !name.isEmpty() && name.codePointCount(0, name.length()) <= 80
                && name.codePoints().noneMatch(Character::isISOControl);
    }

    static IllegalArgumentException invalid() {
        return new IllegalArgumentException("ACCOUNT_GRANTS_INVALID");
    }

    private AccountGrants() {}
}
