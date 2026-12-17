package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.node.ObjectNode;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class TargetAdditionScopeTest {
    @Test void onlyTheNewSinksPinMayChange() throws Exception {
        var before=(ObjectNode)Codec.JSON.readTree("""
                {"targets":[{"id":"first"}],"connectionBindings":{"source":{"id":"source","revision":"s1"},
                 "targets":{"first":{"id":"events","revision":"v1","role":"SINK"}}}}
                """);
        var after=before.deepCopy();
        after.withArray("targets").addObject().put("id","second");
        assertThrows(IllegalArgumentException.class,()->OfflineTargetAddition.requireUnchangedScope(before,after.deepCopy(),1));
        var pins=(ObjectNode)after.at("/connectionBindings/targets");
        var added=pins.putObject("second").put("id","other").put("revision","v2").put("role","SINK");
        OfflineTargetAddition.requireUnchangedScope(before,after.deepCopy(),1);
        added.put("role","SOURCE");
        assertThrows(IllegalArgumentException.class,()->OfflineTargetAddition.requireUnchangedScope(before,after.deepCopy(),1));
        added.put("role","SINK");
        ((ObjectNode)pins.get("first")).put("revision","v3");
        assertThrows(IllegalArgumentException.class,()->OfflineTargetAddition.requireUnchangedScope(before,after.deepCopy(),1));
    }
}
