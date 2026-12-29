package io.github.rivomesh;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.cdc.JdbcSink;
import io.github.rivomesh.cdc.TableRouting;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class ClickHouseConfigTest {
    private PipelineConfig config() {
        return new PipelineConfigTest().config();
    }

    private static ObjectNode options(PipelineConfig.Target target) {
        if (target.legacyAnalyticalGroup("clickhouse") == null)
            target.setLegacyAnalyticalGroup("clickhouse", Model.JSON.createObjectNode());
        return (ObjectNode) target.legacyAnalyticalGroup("clickhouse");
    }

    @Test void jdbcStyleUrlIsAcceptedForSourceAndTarget() {
        String url = "jdbc:clickhouse://a:21426,b:21426/my_db?ssl=true&sslmode=none";
        var task = config();
        var target = task.targets.getFirst();
        target.setProductId("CLICKHOUSE");
        target.url = url;
        target.password = "fixture";
        task.validate();
        io.github.rivomesh.cdc.CatalogSnapshots.validateSourceEndpoint("CLICKHOUSE",url);
    }

    @Test void analyticalCatalogSnapshotsPreserveSourceIdentityAndRejectMultiTableFeeds() {
        for (var source : Map.of("CLICKHOUSE", "https://clickhouse:8443/",
                "DORIS", "jdbc:mysql://source:3306/?sslMode=VERIFY_IDENTITY").entrySet()) {
            var task = config();
            task.source.type = source.getKey();
            task.source.topology = "SINGLE";
            task.source.jdbc = new Config.JdbcSource();
            task.source.jdbc.url = source.getValue();
            task.sourceTables.put("orders", List.of("events"));
            task.sourceTables.put("inventory", List.of("stock"));
            var target = task.targets.getFirst();
            target.syncMode = PipelineConfig.SyncMode.SNAPSHOT_ONLY;
            assertDoesNotThrow(task::validate, source.getKey());
            assertEquals(source.getKey(), task.effectiveSourceType());
            target.syncMode = PipelineConfig.SyncMode.SNAPSHOT_AND_INCREMENTAL;
            assertEquals("CATALOG_CHANGE_TABLE_REQUIRED",
                    assertThrows(IllegalArgumentException.class, task::validate).getMessage(), source.getKey());
        }
    }

    @Test void clickHouseChangesOnlyUsesThePublicationCutForNewStandaloneMaterializations() {
        var task = config();
        var target = task.targets.getFirst();
        target.setProductId("CLICKHOUSE");
        target.url = "http://clickhouse:8123";
        target.password = "fixture-password";
        target.syncMode = PipelineConfig.SyncMode.INCREMENTAL_ONLY;
        task.validate();

        assertTrue(target.usesPublicationStart());
        assertEquals(Set.of(target.id), task.journalSettings().incrementalOnlyTargets);
        options(target).put("autoCreate", false);
        assertEquals("TARGET_INCREMENTAL_MODE_UNSUPPORTED_PROFILE",
                assertThrows(IllegalArgumentException.class, task::validate).getMessage());
        options(target).put("autoCreate", true);
        options(target).put("keeperReplicas", 3);
        assertEquals("TARGET_INCREMENTAL_MODE_UNSUPPORTED_PROFILE",
                assertThrows(IllegalArgumentException.class, task::validate).getMessage());
    }

    @Test void clickHouseReadOnlyBackupKeepsTheOriginalSnapshotForAnExplicitRoute() {
        var task = config();
        var target = task.targets.getFirst();
        target.setProductId("CLICKHOUSE");
        target.url = "http://clickhouse:8123";
        target.password = "fixture-password";
        target.syncMode = PipelineConfig.SyncMode.INCREMENTAL_ONLY;
        options(target).putObject("backupBaseline").put("database", "seed_backup").put("table", "orders");
        target.tableRoutes.add(new TableRouting.Rule("orders", "orders", "analytics", "orders_live"));
        assertEquals("CLICKHOUSE_BACKUP_BASELINE_PROFILE_UNSUPPORTED",
                assertThrows(IllegalArgumentException.class, task::validate).getMessage());

        target.explicitTablesOnly = true;
        task.validate();
        assertFalse(target.usesPublicationStart());
        assertFalse(task.journalSettings().incrementalOnlyTargets.contains(target.id));
        var original = task.fingerprint();
        options(target).putObject("backupBaseline").put("database", "other_backup").put("table", "orders");
        assertNotEquals(original, task.fingerprint());
    }

    @Test void clickhouseUsesHttpVersionedRowsWithExplicitLimitsAndStableTuning(){
        PipelineConfig c=config();PipelineConfig.Target t=c.targets.get(0);t.setProductId("CLICKHOUSE");t.url="http://clickhouse:8123";t.password="secret";c.validate();assertNotNull(t.legacyAnalyticalGroup("clickhouse"));assertEquals("NONE", options(t).path("secondaryIndexes").asText());String legacy=c.fingerprint();t.setLegacyAnalyticalGroup("clickhouse", null);assertEquals(legacy,c.fingerprint());c.validate();options(t).put("secondaryIndexes", "DATA_SKIPPING");c.validate();String original=c.fingerprint();assertNotEquals(legacy,original);options(t).putNull("secondaryIndexes");assertThrows(IllegalArgumentException.class,c::validate);options(t).put("secondaryIndexes", "NONE");assertEquals(legacy,c.fingerprint());options(t).put("secondaryIndexes", "DATA_SKIPPING");assertEquals(original,c.fingerprint());t.password="rotated";options(t).put("requestTimeoutMillis", 12000);options(t).put("maximumRequestBytes", 8*1024*1024);c.validate();assertEquals(original,c.fingerprint());
        t.url="http://user:secret@clickhouse:8123";assertThrows(IllegalArgumentException.class,c::validate);t.url="http://clickhouse:8123?query=DROP";assertThrows(IllegalArgumentException.class,c::validate);t.url="jdbc:clickhouse://clickhouse/default";assertThrows(IllegalArgumentException.class,c::validate);t.url="http://clickhouse:8123";t.uniquePolicy=JdbcSink.UniquePolicy.PRESERVE;assertThrows(IllegalArgumentException.class,c::validate);t.uniquePolicy=JdbcSink.UniquePolicy.DOWNGRADE_BUSINESS;options(t).put("maximumResponseBytes", 1);assertThrows(IllegalArgumentException.class,c::validate);options(t).put("maximumResponseBytes", 1024);t.setProductId("POSTGRESQL");t.url="jdbc:postgresql://target/db";assertThrows(IllegalArgumentException.class,c::validate);
    }
}
