package io.github.rivomesh.platform;

import java.util.Set;
import java.util.TreeSet;

/** The directory fences new work. Only the task owner may attest to stopped work. */
final class TenantDrain {
    private TenantDrain() {}

    record Proof(String tenant, long version, String task, String node, String fingerprint,
                 String revision, String checkpoint, long epoch, String incarnation) {}

    static Set<String> tasks(AccountDirectory.State state, String tenant) {
        var tasks = new TreeSet<String>();
        for (var owner : state.tenantOwners)
            if (owner.tenant().equals(tenant) && owner.resource().kind() == TenantOwnership.Kind.TASK)
                tasks.add(owner.resource().id());
        return tasks;
    }

    static String transition(AccountDirectory.State old, AccountDirectory.State next, String id) {
        if (id == null) return null;
        var before = old.tenants.get(id);
        var after = next.tenants.get(id);
        return before == null || after == null || before.status() == after.status() ? null : after.status().name();
    }
}
