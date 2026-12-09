package io.github.rivomesh;

import java.util.List;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class AnalyticalSourceConfigTest {
    @Test void nativeAnalyticalSourcesAcceptExplicitTablesAndRequireSnapshots() {
        for (var product : List.of("GBASE_8A", "HIVE")) {
            var task = new PipelineConfigTest().config();
            task.source.type = product;
            task.source.topology = "SINGLE";
            task.source.database = "app";
            task.source.jdbc = new Config.JdbcSource();
            task.source.jdbc.url = switch (product) {
                case "GBASE_8A" -> "jdbc:gbase://source:5258/app?vcName=vc1";
                case "HIVE" -> "jdbc:hive2://source:10000/app;auth=noSasl";
                default -> throw new AssertionError(product);
            };
            task.sourceTables.put("orders", List.of("events"));
            task.sourceTables.put("inventory", List.of("stock"));
            task.targets.getFirst().syncMode = PipelineConfig.SyncMode.SNAPSHOT_ONLY;
            assertDoesNotThrow(task::validate, () -> product);
            assertEquals(product, task.effectiveSourceType());
            String original = task.fingerprint();
            task.source.jdbc.url = task.source.jdbc.url.replace("source:", "other:");
            assertNotEquals(original, task.fingerprint());
            assertFalse(PipelineConfig.externalJournalProduct(product));
            task.targets.getFirst().syncMode = PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL;
            assertThrows(IllegalArgumentException.class, task::validate, () -> product);
        }
    }
}
