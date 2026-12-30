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

    @Test void gridDocumentsDoNotExpandRestrictedQueryParameters() {
        var text = BoundedSelect.Type.TEXT;
        String document = "字".repeat(182);
        assertThrows(ConnectionQuery.Failure.class, () -> text.validate(document));
        assertDoesNotThrow(() -> text.validate(document, WorkspaceWrites.MAX_BATCH_BYTES));
        for (var invalid : List.of("x".repeat(WorkspaceWrites.MAX_BATCH_BYTES + 1), "x\0", "\uD800"))
            assertThrows(ConnectionQuery.Failure.class, () -> text.validate(invalid, WorkspaceWrites.MAX_BATCH_BYTES));
    }

    @Test void pathsRequireCompatibleOwnerAndExactGrant() {
        assertEquals(Set.of(Path.SUBMIT),paths(member(WORKSPACE_WRITE_SUBMIT),"orders",true));
        assertEquals(Set.of(Path.DIRECT),paths(member(WORKSPACE_WRITE_DIRECT),"orders",true));
        assertTrue(paths(member(WORKSPACE_WRITE_APPROVE),"orders",true).isEmpty());
        assertTrue(paths(member(WORKSPACE_WRITE_DIRECT),"other",true).isEmpty());
        assertTrue(paths(member(WORKSPACE_WRITE_DIRECT),"orders",false).isEmpty());
    }

    @Test void directSqlCannotRequestNativeOperations() throws Exception {
        var actor = member(WORKSPACE_WRITE_DIRECT);
        assertEquals(Set.of(Path.DIRECT), paths(actor,"orders",true));
        var refs = new WorkspaceResultReferences(java.time.Clock.systemUTC());
        var scope = new WorkspaceResultReferences.Scope("tenant","user","session","orders","db","rev","acl");
        for (String action : List.of("PUBLISH","OPERATE","RESET_OFFSET","PURGE","DELETE_INDEX","UPDATE_DOCUMENT")) {
            var body = io.github.rivomesh.Model.JSON.createObjectNode().put("planId","unknown").put("version",1)
                    .put("action",action).put("reason","test");
            // The SQL path parser must reject the action before attempting plan lookup.
            assertEquals("WORKSPACE_BATCH_INVALID", assertThrows(IllegalArgumentException.class,()->resolve(refs,scope,body)).getMessage());
        }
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
