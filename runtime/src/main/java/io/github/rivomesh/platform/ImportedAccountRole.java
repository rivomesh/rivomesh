package io.github.rivomesh.platform;

import java.util.List;

import static io.github.rivomesh.platform.AccountGrants.Permission;
import static io.github.rivomesh.platform.AccountGrants.Scope;

record ImportedAccountRole(Kind kind, String id, AccountGrants.Grant grant, List<String> members) {
    enum Kind { TASK, WORKSPACE }

    ImportedAccountRole {
        if (kind == null || !AccountDirectory.id(id) || grant == null || grant.scope() != Scope.SELECTED)
            throw invalid();
        if (kind == Kind.WORKSPACE) workspace(grant, members);
        else task(grant, members);
        members = members.stream().sorted().toList();
    }

    String key() {
        return kind.name() + "/" + id;
    }

    AccountGrants.Role unified() {
        return new AccountGrants.Role(id, List.of(grant), members);
    }

    static ImportedAccountRole of(String id, AccountDirectory.WorkspaceRole role) {
        var grant = new AccountGrants.Grant(Permission.WORKSPACE_READ, Scope.SELECTED, List.of(role.connectionId()));
        return new ImportedAccountRole(Kind.WORKSPACE, id, grant, role.members());
    }

    static ImportedAccountRole of(String id, AccountDirectory.TaskRole role) {
        var permission = role.permission() == AccountDirectory.TaskPermission.READ ? Permission.TASK_READ : Permission.TASK_CONTROL;
        var grant = new AccountGrants.Grant(permission, Scope.SELECTED, role.taskIds());
        return new ImportedAccountRole(Kind.TASK, id, grant, role.members());
    }

    AccountDirectory.WorkspaceRole workspace() {
        return workspace(grant, members);
    }

    AccountDirectory.TaskRole task() {
        return task(grant, members);
    }

    ImportedAccountRole without(String user) {
        return new ImportedAccountRole(kind, id, grant, members.stream().filter(id -> !id.equals(user)).toList());
    }

    private static AccountDirectory.WorkspaceRole workspace(AccountGrants.Grant grant, List<String> members) {
        if (grant.permission() != Permission.WORKSPACE_READ || grant.resourceIds().size() != 1) throw invalid();
        return new AccountDirectory.WorkspaceRole(grant.resourceIds().getFirst(), members);
    }

    private static AccountDirectory.TaskRole task(AccountGrants.Grant grant, List<String> members) {
        var permission = switch (grant.permission()) {
            case TASK_READ -> AccountDirectory.TaskPermission.READ;
            case TASK_CONTROL -> AccountDirectory.TaskPermission.CONTROL;
            default -> throw invalid();
        };
        return new AccountDirectory.TaskRole(grant.resourceIds(), permission, members);
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("ACCOUNT_ROLE_MIGRATION_INVALID");
    }
}
