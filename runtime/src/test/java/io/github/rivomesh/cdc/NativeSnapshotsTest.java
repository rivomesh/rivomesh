package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.NativeSnapshotProvider;
import io.github.rivomesh.platform.TaskService;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

final class NativeSnapshotsTest {
    @Test void retainsLegacyProductIdsForEitherAssembly() {
        for (String product : List.of("OPENSEARCH", "QDRANT", "APACHE_AGE")) {
            assertTrue(NativeSnapshots.legacy(product));
            assertTrue(NativeSnapshots.supports(product));
            var target = Codec.decode("{\"product\":\"" + product + "\"}", PipelineConfig.Target.class);
            assertEquals(product, target.productId());
            assertTrue(target.providedNative());
            assertEquals(product, Codec.JSON.valueToTree(target).path("product").asText());
        }
    }

    @Test void discoversAProviderWithoutChangingTheProductEnum() {
        var provider = provider("NATIVE_FIXTURE", "fixture-snapshot-v1");
        var discovered = NativeSnapshots.discover(List.of(provider));
        assertSame(provider, discovered.get("NATIVE_FIXTURE"));
        assertEquals("fixture-snapshot-v1", discovered.get("NATIVE_FIXTURE").profile().id());
    }

    @Test void rejectsDuplicateDescriptorsAndReservedProducts() {
        var provider = provider("NATIVE_FIXTURE", "FIXTURE_V1");
        assertEquals("NATIVE_SNAPSHOT_DUPLICATE_PRODUCT NATIVE_FIXTURE",
                assertThrows(IllegalStateException.class,
                        () -> NativeSnapshots.discover(List.of(provider, provider))).getMessage());
        assertEquals("NATIVE_SNAPSHOT_PRODUCT_RESERVED POSTGRESQL",
                assertThrows(IllegalStateException.class, () -> NativeSnapshots.discover(List.of(
                        provider("POSTGRESQL", "FIXTURE_V1")))).getMessage());
        assertEquals("NATIVE_SNAPSHOT_DESCRIPTOR_INVALID",
                assertThrows(IllegalStateException.class, () -> NativeSnapshots.discover(List.of(
                        provider("NATIVE_FIXTURE", "invalid profile!")))).getMessage());
    }

    @Test void reportsMissingProviderAndKeepsCredentialsOutOfDiagnosticStrings() {
        var absent = assertThrows(IllegalArgumentException.class, () -> NativeSnapshots.require("UNKNOWN_NATIVE"));
        assertEquals("NATIVE_SNAPSHOT_PROVIDER_NOT_INSTALLED", TaskService.safeCode(absent));
        var login = NativeSnapshots.login("https://fixture.invalid", "fixture-user", "fixture-secret");
        assertFalse(login.toString().contains(login.credential()));
    }

    private static Stub provider(String product, String profile) {
        return new Stub(new NativeSnapshotProvider.Profile(product, profile, "FIXTURE", "TABLE",
                NativeSnapshotProvider.Workspace.SELECT));
    }

    private record Stub(NativeSnapshotProvider.Profile profile) implements NativeSnapshotProvider {
        @Override public void validateEndpoint(String endpoint) { throw new UnsupportedOperationException(); }
        @Override public void validateSource(SourceSettings settings) { throw new UnsupportedOperationException(); }
        @Override public void validateSink(SinkSettings settings) { throw new UnsupportedOperationException(); }
        @Override public SourceAdapter openSource(SourceSettings settings) { throw new UnsupportedOperationException(); }
        @Override public SinkAdapter openSink(SinkSettings settings, PublicationStore store) { throw new UnsupportedOperationException(); }
        @Override public void validateTable(SinkSettings settings, TableSchema table) { throw new UnsupportedOperationException(); }
        @Override public String checkTarget(SinkSettings settings, List<TableSchema> tables) { throw new UnsupportedOperationException(); }
        @Override public String outputName(SinkSettings settings, TableSchema table) { throw new UnsupportedOperationException(); }
        @Override public String columnType(TableSchema.Column column) { throw new UnsupportedOperationException(); }
        @Override public String probe(Login login) { throw new UnsupportedOperationException(); }
        @Override public List<CatalogItem> catalog(Login login, CatalogSelection selection) { throw new UnsupportedOperationException(); }
    }
}
