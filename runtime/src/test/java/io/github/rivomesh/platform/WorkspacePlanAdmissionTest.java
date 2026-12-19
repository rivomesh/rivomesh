package io.github.rivomesh.platform;

import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static io.github.rivomesh.platform.WorkspacePlanAdmission.*;
import static io.github.rivomesh.platform.AccountGrants.Permission.*;
import static org.junit.jupiter.api.Assertions.*;

class WorkspacePlanAdmissionTest {
    private AccessControl.Principal member(AccountGrants.Permission permission) {
        var grant = new AccountGrants.Grant(permission,AccountGrants.Scope.SELECTED,List.of("orders"));
        return new AccessControl.Principal("user",PlatformConfig.Role.MEMBER,null,"rev",null,
                new AccountGrants.Effective(List.of(grant)),"user");
    }

    @Test void pathsRequireCompatibleOwnerAndExactGrant() {
        assertEquals(Set.of(Path.SUBMIT),paths(member(WORKSPACE_WRITE_SUBMIT),"orders",true));
        assertEquals(Set.of(Path.DIRECT),paths(member(WORKSPACE_WRITE_DIRECT),"orders",true));
        assertTrue(paths(member(WORKSPACE_WRITE_APPROVE),"orders",true).isEmpty());
        assertTrue(paths(member(WORKSPACE_WRITE_DIRECT),"other",true).isEmpty());
        assertTrue(paths(member(WORKSPACE_WRITE_DIRECT),"orders",false).isEmpty());
    }

    @Test void sealedClaimSurvivesRestartAndForbidsChangingPathOrRequest(@TempDir java.nio.file.Path home) throws Exception {
        var scope = new WorkspaceResultReferences.Scope("tenant","user","session","orders","db","revision","grant");
        var plan = new WorkspaceResultReferences.Plan("plan",1,Long.MAX_VALUE,"TEST",1,"db","public","orders",
                List.of(),"profile",List.of("SUBMIT","DIRECT"));
        var store = new WorkspaceWriteStore(home,"executor");
        var claim = reserve(store,scope,plan,"profile",Path.SUBMIT,"ticket","request");
        var reopened = new WorkspaceWriteStore(home,"executor");
        assertEquals(claim,reserve(reopened,scope,plan,"profile",Path.SUBMIT,"ticket","request"));
        assertThrows(TaskService.Conflict.class,()->reserve(reopened,scope,plan,"profile",Path.DIRECT,"ticket","request"));
        assertThrows(TaskService.Conflict.class,()->reserve(reopened,scope,plan,"profile",Path.SUBMIT,"ticket","another"));
        assertThrows(TaskService.Conflict.class,()->reserve(reopened,scope,plan,"changed",Path.SUBMIT,"ticket","request"));
    }
}
