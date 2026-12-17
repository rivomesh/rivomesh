package io.github.rivomesh.platform;

import java.util.Map;
import java.util.List;
import java.util.Objects;

/** Signed inside the existing command envelope. Null is valid only for pre-migration tasks. */
record TenantExecution(String tenant, long version, String authorization, String task, String node, String operation,
                       @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                       Long concurrentLimit) {
    static String owner(AccountDirectory.State state, String task) {
        for (var row : state.tenantOwners)
            if (row.resource().kind() == TenantOwnership.Kind.TASK && row.resource().id().equals(task))
                return row.tenant();
        return null;
    }

    static TenantExecution require(AccountDirectory.State state, String task, String node, String operation,
                                   Map<String,List<String>> assignments) {
        if (state == null) return null;
        String tenant = owner(state,task);
        if (tenant == null && !state.tenants.containsKey(TenantOwnership.DEFAULT)) return null;
        var owner = tenant == null ? null : state.tenants.get(tenant);
        if (owner == null || owner.status() != TenantDirectory.Status.ACTIVE)
            throw new TaskService.Conflict("TENANT_TASK_UNAVAILABLE");
        var allowed = assignments.get(node);
        if (allowed == null || !allowed.contains("*") && !allowed.contains(tenant))
            throw new TaskService.Conflict("TENANT_NODE_NOT_ASSIGNED");
        return new TenantExecution(tenant,owner.version(),state.revision,task,node,operation,
                owner.quotas().get(TenantDirectory.Quota.CONCURRENT_TASKS));
    }

    static boolean current(AccountDirectory.State state, TenantExecution binding, String task, String node, String operation) {
        String tenant = owner(state,task);
        if (binding == null) return tenant == null && !state.tenants.containsKey(TenantOwnership.DEFAULT);
        if (!binding.tenant.equals(tenant)) return false;
        var owner = state.tenants.get(binding.tenant);
        return owner != null && owner.status() == TenantDirectory.Status.ACTIVE && owner.version() == binding.version
                && state.revision.equals(binding.authorization) && task.equals(binding.task) && node.equals(binding.node)
                && Objects.equals(operation,binding.operation)
                && Objects.equals(owner.quotas().get(TenantDirectory.Quota.CONCURRENT_TASKS),binding.concurrentLimit);
    }
}
