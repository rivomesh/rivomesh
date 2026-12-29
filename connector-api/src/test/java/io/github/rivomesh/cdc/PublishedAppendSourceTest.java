package io.github.rivomesh.cdc;

import io.github.rivomesh.api.SourcePosition;
import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class PublishedAppendSourceTest {
    @Test void cannotLoseAlreadyObservedPublicationsWhileCursorLags() throws Exception {
        var table = new TableSchema();
        table.id = "orders";
        table.database = "warehouse";
        table.name = "orders";
        var base = (SourceAdapter) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{SourceAdapter.class}, (p, method, args) -> switch (method.getName()) {
                    case "discover" -> List.of(table);
                    case "position" -> new SourcePosition(1, "DORIS", "fixture", Map.of());
                    case "type" -> "DORIS";
                    case "checkTopology", "close" -> null;
                    default -> throw new AssertionError(method.getName());
                });
        var head = new AtomicLong();
        PublishedAppendSource.Read reader = (sql, limit) -> List.of(List.of("v1", Long.toString(head.get())));
        try (var source = new PublishedAppendSource(base, "fixture", 10, reader)) {
            var baseline = source.position();
            head.set(8);
            source.checkTopology(baseline, List.of());
            source.checkTopology(baseline, List.of());
            head.set(7);
            var failure = assertThrows(IllegalStateException.class, () -> source.checkTopology(baseline, List.of()));
            assertEquals("SOURCE_LOG_GAP", failure.getMessage());
        }
    }
}
