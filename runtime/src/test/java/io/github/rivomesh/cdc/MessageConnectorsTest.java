package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.ConnectorProvider;
import io.github.rivomesh.platform.TaskService;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

final class MessageConnectorsTest {
    @Test void discoversTheBuiltInProviderAndItsOwnedResource() {
        var entry = MessageConnectors.require("NATS_JETSTREAM");
        assertEquals("NATS_STREAM_V1",entry.profile().profile());
        assertNotNull(entry.logo());
        assertEquals("/connector-logo/NATS_JETSTREAM/"+Codec.sha256(entry.logo().bytes())+".png",entry.logoUrl());
        assertFalse(MessageConnectors.externalProduct("NATS_JETSTREAM"));
    }

    @Test void rejectsAmbiguousDeclarationsAndRecordsAnIncompatibleSpi() {
        var provider = provider("TEST_RECEIPT",1);
        var failure = assertThrows(IllegalStateException.class, () -> MessageConnectors.discover(List.of(provider,provider)));
        assertTrue(failure.getMessage().startsWith("MESSAGE_CONNECTOR_DUPLICATE_PRODUCT TEST_RECEIPT"));
        var incompatible = MessageConnectors.discover(List.of(provider("TEST_RECEIPT",99))).get("TEST_RECEIPT");
        assertEquals("CONNECTOR_SPI_VERSION_UNSUPPORTED",incompatible.problem());
        assertNull(incompatible.logoUrl());
    }

    @Test void validatesProviderOptionsAndKeepsTheirPhysicalSubset() {
        var entry = MessageConnectors.discover(List.of(provider("TEST_RECEIPT",1))).get("TEST_RECEIPT");
        var normalized = MessageConnectors.options(entry,Map.of("namespace","orders"));
        assertEquals(Map.of("namespace","orders","batchHint","100"),normalized);
        assertEquals(Map.of("namespace","orders"),MessageConnectors.identityOptions(entry,normalized));
        assertThrows(IllegalArgumentException.class, () -> MessageConnectors.options(entry,Map.of()));
        assertThrows(IllegalArgumentException.class,
                () -> MessageConnectors.options(entry,Map.of("namespace","orders","unknown","x")));
    }

    @Test void preservesTheExternalProductIdWithoutAnInstalledProvider() {
        var target = Codec.decode("{\"product\":\"TEST_RECEIPT\"}", PipelineConfig.Target.class);
        assertEquals(TargetProduct.PROVIDED_MESSAGE,target.product);
        assertEquals("TEST_RECEIPT",Codec.JSON.valueToTree(target).path("product").asText());
        var missing = assertThrows(IllegalArgumentException.class, () -> MessageConnectors.require(target.productId()));
        assertEquals("MESSAGE_CONNECTOR_NOT_INSTALLED",missing.getMessage());
        assertEquals("MESSAGE_CONNECTOR_NOT_INSTALLED",TaskService.safeCode(missing));
        assertEquals("CONFIG_INVALID",TaskService.safeCode(new IllegalArgumentException("MESSAGE_CONNECTOR_PRIVATE")));
    }

    private static ConnectorProvider provider(String id, int version) {
        return new ConnectorProvider() {
            public int spiVersion() { return version; }
            public Profile profile() {
                return new Profile(id,"Fixture","HTTP_RECEIPT_FIXTURE_V1",
                        "META-INF/rivomesh/no-logo.png",List.of(
                        new Option("namespace","Namespace","命名空间",true,null,true),
                        new Option("batchHint","Batch hint","批次提示",false,"100",false)));
            }
            public void validateConnection(String endpoint, String username, String credential) {}
            public void validate(Settings settings) {}
            public String destinationKey(Settings settings) { return settings.endpoint(); }
            public void probe(Settings settings) {}
            public ConfirmedPublisher open(Settings settings, String binding) { throw new UnsupportedOperationException(); }
        };
    }
}
