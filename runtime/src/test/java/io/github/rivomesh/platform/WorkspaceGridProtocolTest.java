package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class WorkspaceGridProtocolTest {
    @Test void versionAndOperationMustMatchBeforeDispatch() throws Exception {
        var scope = new WorkspaceResultReferences.Scope("@platform","user","session","conn","db","rev","acl");
        var body = Model.JSON.createObjectNode().put("planId","plan").put("version",1)
                .put("action","DIRECT").put("reason","private");
        var command = WorkspaceGridProtocol.request(WorkspaceWriteRequest.Kind.GRID_SUBMIT,scope,body,"request_001");
        var copy = Model.JSON.readValue(Model.JSON.writeValueAsBytes(command), WorkspaceWriteRequest.class);
        copy.validate();
        assertFalse(copy.toString().contains("private"));
        assertThrows(IllegalArgumentException.class,()->new WorkspaceWriteRequest(copy.kind(),null,0,copy.input(),null).validate());
        assertThrows(IllegalArgumentException.class,()->new WorkspaceWriteRequest(copy.kind(),null,0,body,"request_001").validate());
        ((com.fasterxml.jackson.databind.node.ObjectNode)copy.input()).put("protocol",2);
        assertThrows(IllegalArgumentException.class,copy::validate);
        body.put("sql","unexpected");
        assertThrows(IllegalArgumentException.class,()->WorkspaceGridProtocol.request(
                WorkspaceWriteRequest.Kind.GRID_SUBMIT,scope,body,"request_001").validate());
    }
}
