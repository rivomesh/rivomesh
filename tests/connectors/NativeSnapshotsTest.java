package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.ConnectorCapability.Role;
import io.github.rivomesh.api.NativeSnapshotProvider;
import io.github.rivomesh.api.NativeSnapshotProvider.Preview;
import io.github.rivomesh.platform.TaskService;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

final class NativeSnapshotsTest {
    @Test void previewCellLimitKeepsCompleteCodePoints() {
        String prefix = "x".repeat(Preview.CELL_LIMIT - 1);
        assertEquals(prefix, Preview.clipCell(prefix + "\uD83D\uDE00"));
        assertEquals(prefix + "x", Preview.clipCell(prefix + "x" + "\uD83D\uDE00"));
        assertNull(Preview.clipCell(null));
    }

    @Test void retainsLegacyProductIdsForEitherAssembly() {
        assertFalse(NativeSnapshots.legacyProducts().isEmpty());
        for (String product : NativeSnapshots.legacyProducts()) {
            assertTrue(NativeSnapshots.legacy(product));
            assertTrue(NativeSnapshots.supports(product));
            var target = Codec.decode("{\"product\":\"" + product + "\"}", PipelineConfig.Target.class);
            assertEquals(product, target.productId());
            assertTrue(target.providedNative());
            assertEquals(product, Codec.JSON.valueToTree(target).path("product").asText());
        }
    }

    @Test void sourceOnlyLegacyProductsKeepTheirIdentityWithoutInventingASink() {
        var sourceOnly = NativeSnapshots.legacyProducts().stream().map(NativeSnapshotV1::product)
                .filter(NativeSnapshotV1.Product::sourceOnly).toList();
        assertFalse(sourceOnly.isEmpty());
        for (var legacy : sourceOnly) {
            var provider = NativeSnapshots.find(legacy.product());
            if (provider != null) assertFalse(provider.supportsSink());
            assertNotNull(NativeSnapshots.peerProduct(legacy.product(), Role.SOURCE));
            assertNull(NativeSnapshots.peerProduct(legacy.product(), Role.SINK));
        }
    }

    @Test void discoversAProviderWithoutChangingTheProductEnum() {
        var provider = provider("NATIVE_FIXTURE", "fixture-snapshot-v1");
        var discovered = NativeSnapshots.discover(List.of(provider));
        assertSame(provider, discovered.get("NATIVE_FIXTURE"));
        assertEquals("fixture-snapshot-v1", discovered.get("NATIVE_FIXTURE").profile().id());
    }

    @Test void prefersRoleSpecificPeersAndSupportsProvidersWithoutTheNewMethod() {
        var previous = provider("NATIVE_FIXTURE", "fixture-snapshot-v1");
        var declared = new Stub(previous.profile(), "MYSQL", "MARIADB");
        assertEquals("MYSQL", NativeSnapshots.peerProduct(declared, Role.SOURCE));
        assertEquals("MARIADB", NativeSnapshots.peerProduct(declared, Role.SINK));
        assertEquals(NativeSnapshotV1.defaultPeerProduct(), NativeSnapshots.peerProduct(previous, Role.SINK));
        assertEquals("_SOURCE_SNAPSHOT_PEER_FULL_REQUIRED", NativeSnapshots.sourceAdmissionSuffix("MYSQL"));
        assertThrows(IllegalStateException.class,
                () -> NativeSnapshots.peerProduct(new Stub(previous.profile(), "invalid peer!", null), Role.SOURCE));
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
                NativeSnapshotProvider.Workspace.SELECT), null, null);
    }

    private record Stub(NativeSnapshotProvider.Profile profile, String readPeer, String writePeer) implements NativeSnapshotProvider {
        @Override public String peerProduct(Role role) { return role == Role.SOURCE ? readPeer : writePeer; }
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
