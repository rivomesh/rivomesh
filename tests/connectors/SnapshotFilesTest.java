package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.SnapshotFileProvider;
import io.github.rivomesh.platform.TaskService;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

final class SnapshotFilesTest {
    @Test void discoversGenericMetadataWithoutRequiringALogo() {
        var provider = provider("FILE_FIXTURE", "RIVOMESH_FIXTURE_ROOT", ConnectorProtocol.SPI.version());
        var entry = SnapshotFiles.discover(List.of(provider)).get(provider.profile().product());

        assertSame(provider, entry.provider());
        assertNull(entry.problem());
        assertNull(entry.logoUrl());
        assertEquals("fixture", SnapshotFiles.describe(entry).get("namespace"));
        assertEquals("fixture://local/data", SnapshotFiles.describe(entry).get("endpointExample"));
        assertEquals(true, SnapshotFiles.describe(entry).get("available"));
        assertEquals(List.of("POSTGRESQL"), SnapshotFiles.describe(entry).get("sourcePeers"));
        assertEquals(List.of("POSTGRESQL"), SnapshotFiles.describe(entry).get("sinkPeers"));
    }

    @Test void advertisesIndependentPeerListsAndDistinguishesEmptyFromDefault() {
        var profile = provider("FILE_FIXTURE", "RIVOMESH_FIXTURE_ROOT", ConnectorProtocol.SPI.version()).profile();
        var provider = new Stub(profile, ConnectorProtocol.SPI.version(), Map.of(
                SnapshotFileProvider.Role.SOURCE, Set.of("JDBC_Z", "JDBC_A"),
                SnapshotFileProvider.Role.SINK, Set.of()));
        var entry = SnapshotFiles.discover(List.of(provider)).get(profile.product());

        assertEquals(List.of("JDBC_A", "JDBC_Z"), SnapshotFiles.describe(entry).get("sourcePeers"));
        assertEquals(List.of(), SnapshotFiles.describe(entry).get("sinkPeers"));
        assertTrue(entry.declaresPeers(SnapshotFileProvider.Role.SINK));

        var invalid = new Stub(profile, ConnectorProtocol.SPI.version(), Map.of(
                SnapshotFileProvider.Role.SOURCE, Set.of("jdbc://invalid")));
        assertEquals("SNAPSHOT_FILE_DESCRIPTOR_INVALID",
                assertThrows(IllegalStateException.class, () -> SnapshotFiles.discover(List.of(invalid))).getMessage());
    }

    @Test void rejectsAmbiguousOrUnsafeDescriptors() {
        var provider = provider("FILE_FIXTURE", "RIVOMESH_FIXTURE_ROOT", ConnectorProtocol.SPI.version());
        assertEquals("SNAPSHOT_FILE_DUPLICATE_PRODUCT FILE_FIXTURE",
                assertThrows(IllegalStateException.class,
                        () -> SnapshotFiles.discover(List.of(provider, provider))).getMessage());
        assertEquals("SNAPSHOT_FILE_PRODUCT_RESERVED POSTGRESQL",
                assertThrows(IllegalStateException.class, () -> SnapshotFiles.discover(List.of(
                        provider("POSTGRESQL", "RIVOMESH_FIXTURE_ROOT", ConnectorProtocol.SPI.version())))).getMessage());
        assertEquals("SNAPSHOT_FILE_DESCRIPTOR_INVALID",
                assertThrows(IllegalStateException.class, () -> SnapshotFiles.discover(List.of(
                        provider("FILE_FIXTURE", "PATH", ConnectorProtocol.SPI.version())))).getMessage());
    }

    @Test void retainsV1PeerMetadataForTheLegacyProduct() {
        var profile = provider("PARQUET", "RIVOMESH_FIXTURE_ROOT", ConnectorProtocol.SPI.version()).profile();
        var provider = new Stub(profile, ConnectorProtocol.SPI.version(), Map.of(
                SnapshotFileProvider.Role.SOURCE, Set.of("JDBC_A"),
                SnapshotFileProvider.Role.SINK, Set.of("DATABASE_B")));
        var entry = SnapshotFiles.discover(List.of(provider)).get(profile.product());

        assertEquals(List.of("POSTGRESQL"), SnapshotFiles.describe(entry).get("sourcePeers"));
        assertEquals(List.of("POSTGRESQL"), SnapshotFiles.describe(entry).get("sinkPeers"));
        assertFalse(entry.declaresPeers(SnapshotFileProvider.Role.SINK));
    }

    @Test void reportsAnIncompatibleProviderWithoutAdvertisingAvailability() {
        var provider = provider("FILE_FIXTURE", "RIVOMESH_FIXTURE_ROOT", ConnectorProtocol.SPI.version() + 1);
        var entry = SnapshotFiles.discover(List.of(provider)).get(provider.profile().product());

        assertEquals("CONNECTOR_SPI_VERSION_UNSUPPORTED", entry.problem());
        assertEquals(false, SnapshotFiles.describe(entry).get("available"));
    }

    @Test void preservesSavedProductAndKindWhenItsModuleIsRemoved() {
        var target = Codec.decode("""
                {"product":"FILE_FIXTURE","connectorKind":"FILE_SNAPSHOT"}
                """, PipelineConfig.Target.class);
        var serialized = Codec.JSON.valueToTree(target);

        assertEquals("FILE_FIXTURE", serialized.path("product").asText());
        assertEquals(SnapshotFileProvider.KIND, serialized.path("connectorKind").asText());
        var missing = assertThrows(IllegalArgumentException.class, () -> SnapshotFiles.require(target.productId()));
        assertEquals("SNAPSHOT_FILE_PROVIDER_NOT_INSTALLED", TaskService.safeCode(missing));
    }

    private static Stub provider(String product, String environment, int version) {
        return new Stub(new SnapshotFileProvider.Profile(product, "Mounted fixture", "FILE_FIXTURE_V1",
                "fixture", environment, "fixture://local/data", "META-INF/rivomesh/not-present.png"), version, Map.of());
    }

    private record Stub(SnapshotFileProvider.Profile profile, int spiVersion,
                        Map<Role, Set<String>> peers) implements SnapshotFileProvider {
        @Override public Set<String> snapshotPeers(Role role) { return peers.get(role); }
        @Override public void validateConnection(String endpoint) { throw new UnsupportedOperationException(); }
        @Override public void validateSource(SourceSettings settings) { throw new UnsupportedOperationException(); }
        @Override public void validateSink(SinkSettings settings) { throw new UnsupportedOperationException(); }
        @Override public String probe(String endpoint, Role role) { throw new UnsupportedOperationException(); }
        @Override public List<String> list(String endpoint) { throw new UnsupportedOperationException(); }
        @Override public Preview preview(String endpoint, String file, int maxRows) { throw new UnsupportedOperationException(); }
        @Override public String outputName(SinkSettings settings, TableSchema table) { throw new UnsupportedOperationException(); }
        @Override public void validateTable(SinkSettings settings, TableSchema table) { throw new UnsupportedOperationException(); }
        @Override public SourceAdapter openSource(SourceSettings settings) { throw new UnsupportedOperationException(); }
        @Override public SinkAdapter openSink(SinkSettings settings, PublicationStore store) { throw new UnsupportedOperationException(); }
    }
}
