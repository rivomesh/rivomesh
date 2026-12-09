package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.JdbcReceiptFingerprints.Scope;
import io.github.rivomesh.api.JdbcTargetMaintenance.Relation;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class RouteCutoverTest {
    @Test void sharedReceiptOperationsFenceAllSuppliedCoordinatesAndParticipateInCallerRollback() throws Exception {
        var receipts = JdbcTargets.requireMaintenance("POSTGRESQL").receiptFingerprints();
        var job = new Relation("meta", "job");
        var scope = Scope.atSequence("pipeline", "primary", "generation-a", 12);
        try (var db = java.sql.DriverManager.getConnection("jdbc:h2:mem:cutover_scope")) {
            try (var sql = db.createStatement()) {
                sql.execute("CREATE SCHEMA \"meta\"");
                sql.execute("""
                        CREATE TABLE "meta"."job" (
                            pipeline_id VARCHAR(50), subscription_id VARCHAR(50), generation VARCHAR(50),
                            stream_seq BIGINT, epoch BIGINT, fingerprint VARCHAR(50)
                        )
                        """);
                sql.execute("""
                        INSERT INTO "meta"."job" VALUES
                            ('pipeline','primary','generation-a',12,3,'old'),
                            ('pipeline','primary','generation-b',9,4,'old'),
                            ('pipeline','peer','generation-a',12,3,'old')
                        """);
            }
            db.setAutoCommit(false);
            assertEquals(0, receipts.replace(db, job, Scope.atEpoch("pipeline", "primary", 8), "old", "next"));
            assertEquals(0, receipts.replace(db, job, new Scope("pipeline", "primary", "wrong"), "old", "next"));
            assertEquals(0, receipts.replace(db, job, Scope.atSequence("pipeline", "primary", "generation-a", 9), "old", "next"));
            assertEquals(0, receipts.replace(db, job, scope, "wrong", "next"));
            assertEquals("RECEIPT_AMBIGUOUS", assertThrows(IllegalStateException.class,
                    () -> receipts.read(db, job, new Scope("pipeline", "primary"), "RECEIPT_AMBIGUOUS")).getMessage());
            assertEquals(1, receipts.replace(db, job, scope, "old", "next"));
            assertEquals("next", receipts.read(db, job, Scope.atEpoch("pipeline", "primary", 3), "RECEIPT_AMBIGUOUS"));
            assertEquals("old", receipts.read(db, job, new Scope("pipeline", "peer"), "RECEIPT_AMBIGUOUS"));
            db.rollback();
            assertEquals("old", receipts.read(db, job, scope, "RECEIPT_AMBIGUOUS"));
        }
    }

    @Test void onePhysicalChangeIsSupportedEvenWithAnAdditionalUnchangedDefaultRoute() {
        var before = config();
        var after = config();
        after.targets.getFirst().tableRoutes.add(route("items", "archive", "ledger"));
        after.targets.getFirst().tableRoutes.add(route("accounts", "current", "accounts"));

        assertTrue(RouteCutover.supportsManaged(before, after));
        assertTrue(RouteCutover.supportsManaged(after, before));
    }

    @Test void noOpRouteDeclarationDoesNotAdvertiseACutoverOrOpenTheJournal() {
        var before = config();
        var after = config();
        after.targets.getFirst().tableRoutes.add(route("items", "current", "items"));

        assertNotEquals(before.fingerprint(), after.fingerprint());
        assertUnavailable(before, after, "ROUTE_CUTOVER_ONE_TABLE_REQUIRED");
    }

    @Test void physicalChangesInDifferentSubscriptionsCountAsSeparateMoves() {
        var before = config();
        var after = config();
        addTarget(before, "secondary", "peer");
        var secondary = addTarget(after, "secondary", "peer");
        after.targets.getFirst().tableRoutes.add(route("items", "archive", "ledger"));
        secondary.tableRoutes.add(route("items", "peer_archive", "ledger"));

        assertUnavailable(before, after, "ROUTE_CUTOVER_ONE_TABLE_REQUIRED");
    }

    @Test void aMoveCannotChangeTheAllowlistModeOrAddATableToAnExistingAllowlist() {
        var before = config();
        var after = config();
        var destination = after.targets.getFirst();
        destination.explicitTablesOnly = true;
        destination.tableRoutes.add(route("items", "archive", "ledger"));

        assertUnavailable(before, after, "ROUTE_CUTOVER_TABLE_SCOPE_CHANGED");

        var prior = before.targets.getFirst();
        prior.explicitTablesOnly = true;
        prior.tableRoutes.add(route("accounts", "current", "accounts"));
        destination.tableRoutes.add(route("accounts", "current", "accounts"));
        assertUnavailable(before, after, "ROUTE_CUTOVER_TABLE_SCOPE_CHANGED");
    }

    @Test void previewDistinguishesAnExternalStoreAndAnExistingShardWithoutOpeningTheJournal() {
        var before = config();
        var after = config();
        var destination = after.targets.getFirst();
        destination.tableRoutes.add(route("items", "archive", "ledger"));
        destination.url = "jdbc:postgresql://127.0.0.1:1/another_store";
        assertUnavailable(before, after, "ROUTE_CUTOVER_COLOCATED_POSTGRESQL_REQUIRED");

        destination.url = before.journal.url;
        before.targets.getFirst().tableRoutes.add(new TableRouting.Rule("sales", "items", "current", "items",
                "id", 2, null, null));
        assertUnavailable(before, after, "ROUTE_CUTOVER_SHARDED_PLAN_REQUIRED");
    }

    @Test void theNativeHashParentCanMoveWhenTheLeavesAndKeyArePreserved() {
        var before = config();
        var after = config();
        var leaves = List.of("leaf_a", "leaf_b");
        before.targets.getFirst().tableRoutes.add(new TableRouting.Rule("sales", "items", "current", "items",
                "id", 2, leaves, null));
        var nextRoutes = after.targets.getFirst().tableRoutes;
        nextRoutes.add(new TableRouting.Rule("sales", "items", "archive", "items", "id", 2, leaves, null));
        assertTrue(RouteCutover.supportsManaged(before, after));
        assertTrue(RouteCutover.supportsManaged(after, before));

        nextRoutes.set(0, new TableRouting.Rule("sales", "items", "archive", "items", "id", 2, null, null));
        assertUnavailable(before, after, "ROUTE_CUTOVER_SHARDED_PLAN_REQUIRED");
        nextRoutes.set(0, new TableRouting.Rule("sales", "items", "archive", "new_items", "id", 2, leaves, null));
        assertUnavailable(before, after, "ROUTE_CUTOVER_SHARDED_PLAN_REQUIRED");
    }

    @Test void oneNativeLeafCanChangeSchemasWithoutMovingTheParentOrChangingHashRemainders() {
        var before = config();
        var after = config();
        before.targets.getFirst().tableRoutes.add(hashRoute("current", "id", List.of("leaf_a", "leaf_b")));
        var next = after.targets.getFirst().tableRoutes;
        next.add(hashRoute("current", "id", List.of("moved_leaf", "leaf_b")));
        assertTrue(RouteCutover.supportsManaged(before, after));
        assertTrue(RouteCutover.supportsManaged(after, before));

        next.set(0, hashRoute("archive", "id", List.of("moved_leaf", "leaf_b")));
        assertUnavailable(before, after, "ROUTE_CUTOVER_SHARDED_PLAN_REQUIRED");
        next.set(0, hashRoute("current", "other_id", List.of("moved_leaf", "leaf_b")));
        assertUnavailable(before, after, "ROUTE_CUTOVER_SHARDED_PLAN_REQUIRED");
        next.set(0, hashRoute("current", "id", List.of("moved_leaf", "leaf_b", "leaf_c")));
        assertUnavailable(before, after, "ROUTE_CUTOVER_SHARDED_PLAN_REQUIRED");
    }

    @Test void oneSubscriptionCanRelocateMultipleLeafSchemasAsOneCut() {
        var before = config();
        var after = config();
        before.targets.getFirst().tableRoutes.add(hashRoute("current", "id", List.of("leaf_a", "leaf_b", "leaf_c")));
        var next = after.targets.getFirst().tableRoutes;
        next.add(hashRoute("current", "id", List.of("leaf_b", "leaf_a", "leaf_c")));
        assertTrue(RouteCutover.supportsManaged(before, after));
        assertTrue(RouteCutover.supportsManaged(after, before));

        next.set(0, hashRoute("current", "id", List.of("shared_leaf", "shared_leaf", "leaf_c")));
        assertTrue(RouteCutover.supportsManaged(before, after));
        next.set(0, hashRoute("archive", "id", List.of("shared_leaf", "shared_leaf", "leaf_c")));
        assertUnavailable(before, after, "ROUTE_CUTOVER_SHARDED_PLAN_REQUIRED");
    }

    @Test void aHashParentCanRenameWithItsDerivedLeavesInTheirExistingSchemas() {
        var before = config();
        var after = config();
        var leaves = List.of("leaf_a", "leaf_b");
        before.targets.getFirst().tableRoutes.add(hashRoute("current", "id", leaves));
        var next = after.targets.getFirst().tableRoutes;
        next.add(new TableRouting.Rule("sales", "items", "current", "renamed", "id", 2, leaves, null));
        assertTrue(RouteCutover.supportsManaged(before, after));
        assertTrue(RouteCutover.supportsManaged(after, before));

        next.set(0, new TableRouting.Rule("sales", "items", "archive", "renamed", "id", 2, leaves, null));
        assertUnavailable(before, after, "ROUTE_CUTOVER_SHARDED_PLAN_REQUIRED");
        next.set(0, new TableRouting.Rule("sales", "items", "current", "renamed", "id", 2, List.of("leaf_b", "leaf_a"), null));
        assertUnavailable(before, after, "ROUTE_CUTOVER_SHARDED_PLAN_REQUIRED");
        next.set(0, new TableRouting.Rule("sales", "items", "current", "renamed", "different_key", 2, leaves, null));
        assertUnavailable(before, after, "ROUTE_CUTOVER_SHARDED_PLAN_REQUIRED");
    }

    @Test void oneExplicitTableCanResizeItsExistingParentWithExplicitLeafSchemaPlacements() {
        var before=config();
        var after=config();
        var original=before.targets.getFirst();
        var candidate=after.targets.getFirst();
        original.explicitTablesOnly=true;
        candidate.explicitTablesOnly=true;
        original.tableRoutes.add(hashRoute("current","id",List.of("current","current")));
        candidate.tableRoutes.add(hashRoute("current","id",List.of("current","current","current","current")));
        for(int count=3;count<=32;count++){
            candidate.tableRoutes.set(0,hashRoute("current","id",java.util.Collections.nCopies(count,"current")));
            assertTrue(RouteCutover.supportsManaged(before,after),"2 to "+count);
            assertTrue(RouteCutover.supportsManaged(after,before),count+" to 2");
        }
        for(int count:List.of(1,33)){
            candidate.tableRoutes.set(0,hashRoute("current","id",java.util.Collections.nCopies(count,"current")));
            assertFalse(RouteCutover.supportsManaged(before,after));
            assertEquals("HASH_SHARD_ROUTE_INVALID",assertThrows(IllegalArgumentException.class,
                    ()->RouteCutover.apply(before,after)).getMessage());
        }

        candidate.tableRoutes.set(0,hashRoute("current","id",List.of("current","current","other","current")));
        assertTrue(RouteCutover.supportsManaged(before,after));
        assertTrue(RouteCutover.supportsManaged(after,before));
        candidate.tableRoutes.set(0,hashRoute("current","id",List.of("current","current","information_schema","current")));
        assertUnavailable(before,after,"ROUTE_CUTOVER_SHARDED_PLAN_REQUIRED");
        candidate.tableRoutes.set(0,hashRoute("current","other_key",List.of("current","current","current","current")));
        assertUnavailable(before,after,"ROUTE_CUTOVER_SHARDED_PLAN_REQUIRED");
        candidate.tableRoutes.set(0,hashRoute("current","id",List.of("current","current","current","current")));
        addTarget(before,"secondary","other");
        addTarget(after,"secondary","other");
        assertUnavailable(before,after,"ROUTE_CUTOVER_SHARDED_PLAN_REQUIRED");
    }

    private static void assertUnavailable(PipelineConfig before, PipelineConfig after, String code) {
        assertFalse(RouteCutover.supportsManaged(before, after));
        assertEquals(code, RouteCutover.managedBlocker(before, after));
        assertEquals(code, assertThrows(IllegalArgumentException.class,
                () -> RouteCutover.apply(before, after)).getMessage());
    }

    private static PipelineConfig config() {
        var config = new PipelineConfig();
        config.pipelineId = "sales";
        config.databases.add("sales");
        config.journal.mode = "EXTERNAL";
        config.journal.product = TargetProduct.PROVIDED_JDBC;
        config.journal.url = "jdbc:postgresql://127.0.0.1:1/receipts";
        config.journal.username = "fixture";
        addTarget(config, "primary", "current");
        return config;
    }

    private static PipelineConfig.Target addTarget(PipelineConfig config, String id, String namespace) {
        var target = new PipelineConfig.Target();
        target.id = id;
        target.product = TargetProduct.PROVIDED_JDBC;
        target.url = config.journal.url;
        target.username = config.journal.username;
        target.metadataSchema = "receipts_" + id;
        target.mappings.put("sales", namespace);
        config.targets.add(target);
        return target;
    }

    private static TableRouting.Rule route(String table, String namespace, String destination) {
        return new TableRouting.Rule("sales", table, namespace, destination);
    }

    private static TableRouting.Rule hashRoute(String parent, String key, List<String> leaves) {
        return new TableRouting.Rule("sales", "items", parent, "items", key, leaves.size(), leaves, null);
    }
}
