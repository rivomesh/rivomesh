package io.github.rivomesh.api;

import io.github.rivomesh.api.FidelityProvider.*;
import io.github.rivomesh.cdc.Codec;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class FidelityProviderTest {
    private final Scope scope = new Scope("test", "1", "native", "single", "object-12", "rev-2");

    @Test void preservesOpaqueParametersOrderDuplicatesAndMissingFields() {
        var header = new Descriptor("header", "x", "bytes", "binary",
                Map.of("vendor.future", "AAEAAA=="), List.of(), "base64");
        var missing = new Descriptor("field", "absent", "missing", "missing", Map.of(), List.of(), "none");
        var document = new Descriptor("document", "root", "bson", "object",
                Map.of("precision", "38", "scale", "6"), List.of(header, missing, header), "utf8");
        FidelityProvider provider = requested -> java.util.Optional.of(new Description(1, requested, document));
        var result = FidelityProvider.lookup(provider, scope).orElseThrow();
        var copy = Codec.decode(Codec.encode(result), Description.class);
        assertEquals(result, copy);
        assertArrayEquals(new byte[]{0, 1, 0, 0}, java.util.Base64.getDecoder().decode(
                copy.root().children().get(2).parameters().get("vendor.future")));
        assertThrows(UnsupportedOperationException.class, () -> copy.root().children().clear());
        assertThrows(IllegalArgumentException.class, () -> new Description(2, scope, document));
        assertThrows(IllegalStateException.class, () -> FidelityProvider.lookup((FidelityProvider) ignored -> java.util.Optional.of(result),
                new Scope("test", "1", "native", "single", "object-99", "rev-2")));
    }

    @Test void jsonPairRequiresTheCompleteProfileScope() {
        var profile = new NativeSnapshotProvider.Profile("test", "v1", "TEST", "item", NativeSnapshotProvider.Workspace.QUERY);
        var pair = new Scope("test", "v1", "PAIR", "SINGLE", "v1", "1");
        var root = new Descriptor("PAIR", "test", "v1", "item", Map.of("peer", "test"), List.of(), "JSON");
        assertEquals(new Description(1, pair, root), profile.describeJsonPair(pair, "item").orElseThrow());
        for (Scope other : List.of(
                new Scope("peer", "v1", "PAIR", "SINGLE", "v1", "1"),
                new Scope("test", "v2", "PAIR", "SINGLE", "v1", "1"),
                new Scope("test", "v1", "pair", "SINGLE", "v1", "1"),
                new Scope("test", "v1", "PAIR", "MULTI", "v1", "1"),
                new Scope("test", "v1", "PAIR", "SINGLE", "v2", "1"),
                new Scope("test", "v1", "PAIR", "SINGLE", "v1", "2"))) {
            assertTrue(profile.describeJsonPair(other, "item").isEmpty(), other::toString);
        }
    }

    @Test void changeScopePermitsAnImplicitTableButRejectsMultipleSelections() {
        var selection = Map.of("ns", List.of("one"));
        new NativeSnapshotProvider.SourceSettings(null, "id", "v1", List.of("ns"), Map.of()).requireSingleChangeScope();
        new NativeSnapshotProvider.SourceSettings(null, "id", "v1", List.of("ns"), selection).requireSingleChangeScope();
        for (var invalid : List.of(
                new NativeSnapshotProvider.SourceSettings(null, "id", "v1", List.of(), selection),
                new NativeSnapshotProvider.SourceSettings(null, "id", "v1", List.of("ns", "other"), selection),
                new NativeSnapshotProvider.SourceSettings(null, "id", "v1", List.of("ns"), Map.of("ns", List.of("one", "two"))),
                new NativeSnapshotProvider.SourceSettings(null, "id", "v1", List.of("ns"), Map.of("ns", List.of("one"), "other", List.of("two"))))) {
            assertEquals("CATALOG_CHANGE_TABLE_REQUIRED",
                    assertThrows(IllegalArgumentException.class, invalid::requireSingleChangeScope).getMessage());
        }
    }

    @Test void oldPairingsAreUnknown() {
        var legacy = new JdbcTargetPairing() {
            public String sourceProduct() { return "old"; }
            public Set<String> targetProducts() { return Set.of("other"); }
        };
        assertTrue(FidelityProvider.lookup(legacy, scope).isEmpty());
    }
}
