package io.github.rivomesh.platform;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static io.github.rivomesh.platform.AccountGrants.ResourceScope;

/** MT-03. One authoritative snapshot. Missing ownership never implies the default tenant. */
final class TenantOwnership {
    static final String DEFAULT = "default";
    enum Kind { TASK, CONNECTION, FILE }
    record Resource(Kind kind, String id) {
        Resource {
            if (kind == null || id == null || id.isBlank()) throw new IllegalArgumentException("TENANT_RESOURCE_INVALID");
        }
    }
    record Assignment(Resource resource, String tenant) {
        Assignment {
            if (resource == null || !TenantDirectory.validId(tenant))
                throw new IllegalArgumentException("TENANT_ASSIGNMENT_INVALID");
        }
    }

    private final Map<Resource,String> owners;

    TenantOwnership(Collection<Assignment> assignments) {
        var index = new HashMap<Resource,String>();
        for (var entry : assignments) {
            String previous = index.putIfAbsent(entry.resource(), entry.tenant());
            if (previous != null && !previous.equals(entry.tenant()))
                throw new IllegalArgumentException("TENANT_OWNER_CONFLICT");
        }
        owners = Map.copyOf(index);
    }

    boolean assigned(Kind kind, String id) {
        return owners.containsKey(new Resource(kind,id));
    }

    boolean owns(String tenant, Kind kind, String id) {
        return tenant != null && id != null && !id.isBlank() && tenant.equals(owners.get(new Resource(kind,id)));
    }

    // Apply after combining member grants and creator access. Never retain an unrestricted flag.
    ResourceScope restrict(String tenant, Kind kind, ResourceScope grants) {
        if (tenant == null || !grants.available()) return ResourceScope.EMPTY;
        Set<String> ids = grants.all()
                ? owners.entrySet().stream().filter(e -> e.getKey().kind() == kind && tenant.equals(e.getValue()))
                    .map(e -> e.getKey().id()).collect(Collectors.toSet())
                : grants.ids().stream().filter(id -> owns(tenant,kind,id)).collect(Collectors.toSet());
        return ResourceScope.selected(ids);
    }
}
