package io.github.rivomesh.platform;

import java.util.Map;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class WorkspaceReadAccessTest {
    private static ConnectionRegistry.Definition row(WorkspaceReadAccess access) {
        return new ConnectionRegistry.Definition("events","rev","events","KAFKA","local","","","t","t",null,
                Map.of(ConnectionRegistry.Role.SOURCE, new ConnectionRegistry.RoleSettings(null,null,null,null,null,Map.of())),null,null,access);
    }
    @Test void legacySwitchDoesNotGateConnectionPermissions() {
        var old=row(new WorkspaceReadAccess("north","rev","MESSAGE_DIRECTORY_V1","old","user","t",false));
        assertEquals(WorkspaceReadAccess.operations(row(null)),WorkspaceReadAccess.operations(old));
        assertTrue(WorkspaceReadAccess.operations(old).contains(WorkspaceReadAccess.DIRECTORY));
        assertFalse(WorkspaceReadAccess.allows(old,null));
        assertNotEquals(WorkspaceReadAccess.version(old,"north"),WorkspaceReadAccess.version(old,"south"));
        assertNotEquals(WorkspaceReadAccess.version(old,"north"),WorkspaceReadAccess.version(row(null),"north"));
    }
}
