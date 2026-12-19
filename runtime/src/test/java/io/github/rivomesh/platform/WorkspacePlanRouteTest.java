package io.github.rivomesh.platform;

import org.junit.jupiter.api.Test;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class WorkspacePlanRouteTest {
    @Test void pinsOwnerDirectoryAndLiveIncarnationAndRejectsMixedOrMissingNodes() {
        String hash = "1".repeat(64);
        var directory = UUID.randomUUID().toString();
        var owner = new RatisNodeDirectory.ProbeExecutor("a",directory,"boot",1);
        var voters = Set.of("a","b","c");
        var artifacts = new HashMap<>(Map.of("a",hash,"b",hash,"c",hash));
        var proof = new RatisWorkspaceWriteRoutes.PlanRoute(1,owner,hash,42);
        proof.check(owner,42,voters,artifacts);
        assertThrows(TaskService.Conflict.class,()->proof.check(owner,43,voters,artifacts));
        for (var changed:List.of(new RatisNodeDirectory.ProbeExecutor("b",directory,"boot",1),
                new RatisNodeDirectory.ProbeExecutor("a",UUID.randomUUID().toString(),"boot",1),
                new RatisNodeDirectory.ProbeExecutor("a",directory,"other",2))) {
            assertThrows(TaskService.Conflict.class,()->proof.check(changed,42,voters,artifacts));
        }
        for (String old : List.of("DEVELOPMENT","2".repeat(64),"")) {
            artifacts.put("c",old);
            assertThrows(TaskService.Conflict.class,()->proof.check(owner,42,voters,artifacts));
        }
        artifacts.remove("c");
        assertThrows(TaskService.Conflict.class,()->proof.check(owner,42,voters,artifacts));
        assertThrows(TaskService.Conflict.class,()->new RatisWorkspaceWriteRoutes.PlanRoute(2,owner,hash,42)
                .check(owner,42,Set.of("a","b"),artifacts));
    }
}
