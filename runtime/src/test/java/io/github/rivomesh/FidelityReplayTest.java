package io.github.rivomesh;

import io.github.rivomesh.cdc.FidelityPlan;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class FidelityReplayTest {
    private PipelineConfig task(String product) {
        var c = new PipelineConfig();
        c.pipelineId = "pipeline";
        c.source.username = "reader";
        c.source.clusterId = "source";
        c.databases = List.of("orders");
        var target = new PipelineConfig.Target();
        target.id = "sink";
        target.setProductId(product);
        target.username = "writer";
        target.mappings.put("orders", "orders");
        target.url = "jdbc:mysql://target/db";
        if ("POSTGRESQL".equals(product)) {
            c.source.type = product;
            c.source.database = "business";
            c.source.topology = "SINGLE";
            c.source.initializeStructuredSourceOptions("postgresql");
            c.source.structuredSourceOptions("postgresql").put("url", "jdbc:postgresql://source.example:5432/business");
            c.source.structuredSourceOptions("postgresql").put("publication", "feed");
            target.url = "jdbc:postgresql://target/db";
        }
        c.targets.add(target);
        return c;
    }

    @Test void legacyDocumentsKeepTheirOwnFingerprints() throws Exception {
        for (String profile : List.of("default", "integer", "postgresql-scalar-v2", "mysql-scalar-v1")) {
            var task = task(profile.startsWith("mysql") ? "MYSQL" : "POSTGRESQL");
            var target = task.targets.getFirst();
            if (profile.equals("integer")) target.preserveNativeTypes = true;
            if (profile.contains("-")) target.nativeTypeProfile = profile;
            var document = Model.JSON.writeValueAsString(task);
            assertFalse(document.contains("fidelityPlan"));
            var copy = PipelineConfig.parse(document, Path.of("."));
            assertEquals(task.fingerprint(), copy.fingerprint());
            if (!profile.equals("default")) {
                copy.fidelityPlan = new FidelityPlan.Reference(1, "a".repeat(64));
                assertEquals("FIDELITY_LEGACY_PROFILE_CONFLICT", assertThrows(IllegalArgumentException.class,
                        copy::validate).getMessage());
            }
        }
    }

    @Test void incompleteReinspectionFailsBeforeStorageOrConnections() {
        var task = task("POSTGRESQL");
        task.fidelityPlan = new FidelityPlan.Reference(1, "c".repeat(64));
        var engine = new PipelineEngine(task, (journal, lease) -> fail("unexpected retention"), List::of);
        assertEquals("FIDELITY_TARGET_SET_MISMATCH", assertThrows(IllegalArgumentException.class, engine::run).getMessage());
    }

    @Test void pinChangesBothIdentitiesAndCannotRunWithoutInspection() throws Exception {
        var task = task("POSTGRESQL");
        var legacy = task.fingerprint();
        var legacyRoutes = task.fingerprintWithoutTableRoutes();
        task.fidelityPlan = new FidelityPlan.Reference(1, "a".repeat(64));
        var copy = PipelineConfig.parse(Model.JSON.writeValueAsString(task), Path.of("."));
        assertEquals(task.fidelityPlan, copy.fidelityPlan);
        assertNotEquals(legacy, copy.fingerprint());
        assertNotEquals(legacyRoutes, copy.fingerprintWithoutTableRoutes());
        var engine = new PipelineEngine(copy);
        assertEquals("FIDELITY_INSPECTION_REQUIRED", assertThrows(IllegalStateException.class, engine::run).getMessage());
        copy.fidelityPlan = new FidelityPlan.Reference(1, "b".repeat(64));
        assertNotEquals(task.fingerprint(), copy.fingerprint());
        assertEquals("FIDELITY_PLAN_CHANGED", assertThrows(IllegalStateException.class, engine::run).getMessage());
    }
}
