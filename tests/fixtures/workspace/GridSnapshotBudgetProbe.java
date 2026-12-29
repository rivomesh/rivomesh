package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import static io.github.rivomesh.platform.WorkspaceWriteRequest.Kind.*;

/** A page can exceed a command's budget even with small fields. Only the owner bind can grow. */
public final class GridSnapshotBudgetProbe {
    public static void main(String[] args) {
        var scope=new WorkspaceResultReferences.Scope("tenant","actor","session","events","db","r1","a1");
        var body=Model.JSON.createObjectNode();
        body.putObject("origin");
        var rows=body.putArray("originals");
        for(int i=0;i<100;i++){
            var row=rows.addArray();
            for(int j=0;j<15;j++) row.addObject().put("ordinal",j).put("value","field-"+i);
        }
        WorkspaceGridProtocol.request(GRID_BIND,scope,body,null);
        var preview=Model.JSON.createObjectNode().put("revision","r1").put("database","db")
                .put("role","SOURCE").put("result","ticket");
        preview.putArray("changes");
        WorkspaceGridProtocol.request(GRID_PREVIEW,scope,preview,null);
        preview.putArray("changes").add("x".repeat(16384));
        try {
            WorkspaceGridProtocol.request(GRID_PREVIEW,scope,preview,null);
            throw new AssertionError("Oversize preview");
        } catch (IllegalArgumentException expected) {}
        rows.addArray().add("x".repeat(1024*1024));
        try {
            WorkspaceGridProtocol.request(GRID_BIND,scope,body,null);
            throw new AssertionError("Oversize bind");
        } catch (IllegalArgumentException expected) {}
        System.out.println("PASS 100 x 15 snapshot, preview and snapshot budgets");
    }
}
