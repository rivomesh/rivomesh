package io.github.rivomesh;

import io.github.rivomesh.cdc.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class DorisConfigTest {
    private static com.fasterxml.jackson.databind.node.ObjectNode options(PipelineConfig.Target target) {
        return (com.fasterxml.jackson.databind.node.ObjectNode) target.legacyAnalyticalGroup("doris");
    }

    PipelineConfig config(){PipelineConfig c=new PipelineConfigTest().config();PipelineConfig.Target t=c.targets.get(0);t.id="doris";t.setProductId("DORIS");t.url="jdbc:mysql://target:9030/?connectTimeout=0&socketTimeout=0";t.password="";t.setLegacyAnalyticalGroup("doris", Model.JSON.createObjectNode());options(t).put("loadUrl", "http://target:8040");return c;}
    @Test void typedOptionsSeparateMaterializationIdentityFromConnectionTuning(){PipelineConfig c=config();c.validate();assertEquals(3,options(c.targets.get(0)).path("replicas").asInt());String fingerprint=c.fingerprint();PipelineConfig.Target t=c.targets.get(0);t.password="rotated";options(t).put("loadUrl", "https://other-be:8040");options(t).put("requestTimeoutMillis", 5000);assertEquals(fingerprint,c.fingerprint());options(t).put("secondaryIndexes", "NONE");assertNotEquals(fingerprint,c.fingerprint());assertTrue(t.product.materialized());assertFalse(t.product.messaging());}
    @Test void acceptsADorisConnectionWithoutASavedPassword() {
        PipelineConfig config = config();
        PipelineConfig.Target target = config.targets.getFirst();
        target.password = null;
        assertDoesNotThrow(config::validate);
        assertEquals("", DorisTargetProvider.nativeSettings(config.analyticalSettings(target, "fixture")).http.password);
    }
    @Test void unsupportedJournalsPoliciesAndMalformedEndpointConfigurationsAreRejected(){PipelineConfig c=config();PipelineConfig.Target t=c.targets.get(0);t.setLegacyAnalyticalGroup("doris", null);assertThrows(IllegalArgumentException.class,c::validate);t.setLegacyAnalyticalGroup("doris", Model.JSON.createObjectNode());options(t).put("loadUrl", "http://user:password@target:8040");assertThrows(IllegalArgumentException.class,c::validate);options(t).put("loadUrl", "http://target:8040");options(t).putNull("redirectOrigins");assertThrows(IllegalArgumentException.class,c::validate);options(t).putArray("redirectOrigins");options(t).put("replicas", 0);assertThrows(IllegalArgumentException.class,c::validate);options(t).put("replicas", 1);c.validate();c.journal.mode="EXTERNAL";c.journal.product=TargetProduct.PROVIDED_ANALYTICAL;c.journal.url=t.url;assertThrows(IllegalArgumentException.class,c::validate);}
    @Test void finiteSocketsDisableTheConnectorCancellationTimerEvenWhenUrlRequestsIt()throws Exception{try(DorisSqlClient client=new DorisSqlClient("jdbc:mysql://target:9030/?connectTimeout=0&socketTimeout=0&enableQueryTimeouts=true&useServerPrepStmts=false&emulateUnsupportedPstmts=true","user","password",7000)){java.lang.reflect.Field field=DorisSqlClient.class.getDeclaredField("url");field.setAccessible(true);String effective=(String)field.get(client);assertTrue(effective.contains("connectTimeout=5000"));assertTrue(effective.contains("socketTimeout=7000"));assertTrue(effective.contains("enableQueryTimeouts=false"));assertFalse(effective.contains("enableQueryTimeouts=true"));assertTrue(effective.contains("useServerPrepStmts=true"));assertTrue(effective.contains("emulateUnsupportedPstmts=false"));assertFalse(effective.contains("useServerPrepStmts=false"));assertFalse(effective.contains("emulateUnsupportedPstmts=true"));}}

}
