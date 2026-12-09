package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;

import java.nio.file.Path;
import java.util.List;

import static io.github.rivomesh.cdc.AnalyticalReceipts.DataLayout.NAME_COLLISION;
import static io.github.rivomesh.cdc.AnalyticalReceipts.DataLayout.VIEW_AND_METADATA_PLAN_REQUIRED;
import static io.github.rivomesh.cdc.ClickHouseMaterializerAcceptance.change;
import static io.github.rivomesh.cdc.ClickHouseMaterializerAcceptance.require;
import static io.github.rivomesh.cdc.ClickHouseMaterializerAcceptance.row;
import static io.github.rivomesh.cdc.ClickHouseMaterializerAcceptance.sink;
import static io.github.rivomesh.cdc.ClickHouseMaterializerAcceptance.snapshot;
import static io.github.rivomesh.cdc.ClickHouseMaterializerAcceptance.table;
import static io.github.rivomesh.cdc.ClickHouseMaterializerAcceptance.transaction;

/** Run seed with the legacy materializer, then review with the current one on the same journal and warehouse. */
public final class ClickHouseDataLayoutReviewAcceptance {
    private static final String GENERATION = "3e7c599b-5028-4305-b195-92d53f55a0c3";
    private static final String TARGET = "analytics";

    private static ClickHouseLayoutMaintenance layout() {
        var provider = (ClickHouseRecoveryProvider) AnalyticalTargets.require("CLICKHOUSE").provider();
        return new ClickHouseLayoutMaintenance(provider);
    }

    private static io.github.rivomesh.api.AnalyticalMaintenanceProvider.Context context(PipelineConfig config) {
        return AnalyticalReceiptMigration.context(config, TARGET, "CLICKHOUSE");
    }


    @FunctionalInterface private interface Action { void run() throws Exception; }

    public static void main(String[] args) throws Exception {
        var config = PipelineConfig.load(Path.of(args[1]));
        var sourceTable = table("items", false);
        var target = config.targets.getFirst();
        var settings = new ClickHouseMaterializer.Settings();
        settings.pipelineId = config.pipelineId;
        settings.subscriptionId = target.id;
        settings.generation = GENERATION;
        settings.fingerprint = config.fingerprint();
        settings.metadataDatabase = target.metadataSchema;
        settings.mappings.putAll(target.mappings);
        settings.secondaryIndexes = ClickHouseIndexPlan.Mode.valueOf(PipelineConfig.legacyAnalyticalOptions(target).get("secondaryIndexes"));
        settings.http = ClickHouseTargetProvider.http(PipelineConfig.analyticalLogin(target), PipelineConfig.legacyAnalyticalOptions(target));
        if ("seed".equals(args[0])) {
            config.prepareLocalDirectory();
            try (var journal = new JdbcJournal(config.journalSettings())) {
                journal.initialize(config.fingerprint(), GENERATION, config.subscribers());
                var lease = journal.claim("legacy", 20000);
                try (var publisher = sink(journal, lease, settings)) {
                    publisher.activate(lease.epoch);
                    snapshot(journal, lease, publisher, sourceTable, List.of(row(1, "legacy snapshot")));
                    deliver(journal, lease, publisher, sourceTable, 1, 2);
                } finally {
                    journal.release(lease);
                }
            }
            System.out.println("PASS legacy ClickHouse snapshot and sequence 1 seeded");
            return;
        }
        require("review".equals(args[0]), "Unknown fixture phase");
        try (var client = new ClickHouseHttpClient(settings.http);
             var journal = new JdbcJournal(config.existingJournalSettings())) {
            var lease = journal.claim("active", 20000);
            try {
                expect("CLICKHOUSE_DATA_LAYOUT_REVIEW_STOP_WORKER_REQUIRED",
                        () -> layout().reviewData(context(config)));
            } finally {
                journal.release(lease);
            }
            expect("CLICKHOUSE_RECEIPT_MIGRATION_REQUIRED",
                    () -> layout().reviewData(context(config)));
            var root = AnalyticalReceiptMigration.migrate(config, TARGET, "CLICKHOUSE", null);
            var initial = layout().reviewData(context(config));
            require(initial.acknowledged() == 1 && initial.receiptTableIdentity().equals(root.tableIdentity()),
                    "Review did not retain the durable receipt identity");
            var relation = initial.relations().getFirst();
            require(initial.relations().size() == 1 && relation.status() == VIEW_AND_METADATA_PLAN_REQUIRED
                    && relation.dataName().startsWith("rm3_data_") && relation.currentDataName().startsWith("rm_data_")
                    && relation.viewName().equals("items"), "Legacy data or view was not identified");
            String view = ClickHouseMaterializer.q(relation.namespace()) + "." + ClickHouseMaterializer.q(relation.viewName());
            String current = ClickHouseMaterializer.q(relation.dataNamespace()) + "." + ClickHouseMaterializer.q(relation.currentDataName());
            int before = count(client, view);
            require(before == 2, "Unexpected native row count");
            client.execute("CREATE TABLE " + current + " (id Int64) ENGINE=Memory");
            try {
                var collision = layout().reviewData(context(config)).relations().getFirst();
                require(collision.status() == NAME_COLLISION && collision.dataIdentity().equals(relation.dataIdentity())
                        && collision.collision().name().equals(relation.currentDataName()) && count(client, view) == before
                        && count(client, current) == 0, "Collision was not kept read-only");
            } finally {
                client.execute("DROP TABLE " + current + " SYNC");
            }
            require(layout().reviewData(context(config)).equals(initial),
                    "Repeated review changed the durable cut");
            var resumed = journal.claim("current", 20000);
            try (var publisher = sink(journal, resumed, settings)) {
                publisher.activate(resumed.epoch);
                publisher.prepare(resumed.epoch, sourceTable);
                deliver(journal, resumed, publisher, sourceTable, 2, 3);
            } finally {
                journal.release(resumed);
            }
            var finalReview = layout().reviewData(context(config));
            require(count(client, view) == 3 && finalReview.relations().equals(initial.relations())
                    && finalReview.receiptTableIdentity().equals(initial.receiptTableIdentity())
                    && finalReview.generation().equals(initial.generation()) && finalReview.acknowledged() == 2
                    && !finalReview.checkpointSha256().equals(initial.checkpointSha256())
                    && !finalReview.planSha256().equals(initial.planSha256()),
                    "Existing layout did not resume at the original durable cut");
            System.out.println("PASS stopped ClickHouse data preflight, active lease and legacy receipt refusal, counterpart collision,"
                    + " unchanged UUIDs and view, and restart from sequence 1 through 2");
        }
    }

    private static void deliver(JdbcJournal journal, Journal.Lease lease, MessageSink publisher, TableSchema sourceTable,
                                long sequence, long id) throws Exception {
        var tx = transaction(GENERATION, (int) sequence, change(sourceTable, "event-" + sequence,
                Change.Operation.INSERT, null, row(id, "event-" + sequence)));
        require(journal.append(lease, tx) == sequence, "Unexpected journal sequence");
        publisher.apply(lease.epoch, sequence, tx);
        journal.acknowledge(lease, TARGET, sequence);
    }

    private static int count(ClickHouseHttpClient client, String table) throws Exception {
        return client.query("SELECT count() FROM " + table).path("data").get(0).get(0).asInt();
    }

    private static void expect(String code, Action action) throws Exception {
        try {
            action.run();
            throw new AssertionError("Expected " + code);
        } catch (IllegalStateException rejected) {
            require(code.equals(rejected.getMessage()), "Unexpected refusal " + rejected.getMessage());
        }
    }
}
