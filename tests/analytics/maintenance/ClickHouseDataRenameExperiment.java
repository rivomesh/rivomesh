package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.SyncFailure;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static io.github.rivomesh.cdc.ClickHouseDataLayoutRecovery.State.*;

import static io.github.rivomesh.cdc.ClickHouseMaterializer.literal;
import static io.github.rivomesh.cdc.ClickHouseMaterializer.q;
import static io.github.rivomesh.cdc.ClickHouseMaterializerAcceptance.change;
import static io.github.rivomesh.cdc.ClickHouseMaterializerAcceptance.require;
import static io.github.rivomesh.cdc.ClickHouseMaterializerAcceptance.row;
import static io.github.rivomesh.cdc.ClickHouseMaterializerAcceptance.sink;
import static io.github.rivomesh.cdc.ClickHouseMaterializerAcceptance.table;
import static io.github.rivomesh.cdc.ClickHouseMaterializerAcceptance.transaction;

/** Disposable Atomic warehouse experiment. Run after the legacy layout acceptance fixture's seed phase. */
public final class ClickHouseDataRenameExperiment {
    private static final String TARGET = "analytics";

    private static ClickHouseLayoutMaintenance layout() {
        var provider = (ClickHouseRecoveryProvider) AnalyticalTargets.require("CLICKHOUSE").provider();
        return new ClickHouseLayoutMaintenance(provider);
    }

    private static io.github.rivomesh.api.AnalyticalMaintenanceProvider.Context context(PipelineConfig config) {
        return AnalyticalReceiptMigration.context(config, TARGET, "CLICKHOUSE");
    }


    private record ObjectState(String uuid, String comment, String definition) {}
    private record RegistryState(String hash, String payload) {}

    public static void main(String[] args) throws Exception {
        var config = PipelineConfig.load(Path.of(args[1]));
        var selected = config.targets.getFirst();
        require("clickhouse-layout-review".equals(config.pipelineId) && TARGET.equals(selected.id)
                && selected.url.startsWith("http://127.0.0.1:"), "Use the disposable Atomic fixture");
        if ("resume".equals(args[0])) {
            resume(config);
            return;
        }
        if ("recovery".equals(args[0])) {
            recover(config, Path.of(args[2]));
            return;
        }
        if ("generated-rollback".equals(args[0]) || "generated-forward".equals(args[0])) {
            generated(config, Path.of(args[2]), "generated-rollback".equals(args[0]));
            return;
        }
        require("rename".equals(args[0]), "Unknown fixture phase");
        var rootReceipt = AnalyticalReceiptMigration.migrate(config, TARGET, "CLICKHOUSE", null);
        var original = layout().reviewData(context(config));
        var relation = original.relations().getFirst();
        require(original.acknowledged() == 1 && relation.status() == AnalyticalReceipts.DataLayout.VIEW_AND_METADATA_PLAN_REQUIRED,
                "Expected the legacy backing relation at sequence 1");
        String oldData = qualified(relation.dataNamespace(), relation.dataName());
        String newData = qualified(relation.dataNamespace(), relation.currentDataName());
        String view = qualified(relation.namespace(), relation.viewName());
        String shadowName = "review_shadow_items";
        String shadow = qualified(relation.namespace(), shadowName);
        String root = qualified(relation.dataNamespace(), "rm_ch_" + Codec.sha256(config.pipelineId + ":" + TARGET));
        try (var client = new ClickHouseHttpClient(ClickHouseTargetProvider.http(PipelineConfig.analyticalLogin(selected), PipelineConfig.legacyAnalyticalOptions(selected)))) {
            var oldView = object(client, relation.namespace(), relation.viewName());
            require(oldView.definition.contains("SQL SECURITY INVOKER"), "Unexpected security mode");
            var persisted = registry(client, root, relation.schemaRecordId());
            report("original", client, relation, root);
            client.execute("RENAME TABLE " + oldData + " TO " + newData);
            require(object(client, relation.dataNamespace(), relation.currentDataName()).uuid.equals(relation.dataIdentity()),
                    "Backing rename broke the UUID");
            require(oldView.equals(object(client, relation.namespace(), relation.viewName())), "Rename rewrote the ordinary view");
            expectReadFailure(client, view);
            require(persisted.equals(registry(client, root, relation.schemaRecordId())), "Rename changed the registry");
            report("backing-renamed", client, relation, root);
            requireWorkerRefusal(config, original.generation());

            // Reversing a backing-table rename before editing the view restores the previous layout.
            client.execute("RENAME TABLE " + newData + " TO " + oldData);
            require(count(client, view) == 2 && layout().reviewData(context(config))
                    .relations().equals(original.relations()), "First checkpoint did not roll back exactly");
            client.execute("RENAME TABLE " + oldData + " TO " + newData);

            String newQuery = "SELECT `id`,`value` FROM " + newData + " FINAL WHERE `_rivomesh_deleted`=0";
            String viewOperation;
            try {
                client.execute("ALTER TABLE " + view + " MODIFY QUERY " + newQuery);
                viewOperation = "ALTER_TABLE_MODIFY_QUERY";
            } catch (SyncFailure unsupported) {
                System.out.println("MODIFY QUERY refused with " + unsupported.code);
                String replacement = replaceOnce(oldView.definition, relation.dataName(), relation.currentDataName());
                String shadowDefinition = replaceOnce(replacement, relation.viewName(), shadowName);
                client.execute(shadowDefinition);
                require(count(client, shadow) == 2, "Shadow view cannot read renamed rows");
                client.execute("EXCHANGE TABLES " + view + " AND " + shadow);
                require(oldView.uuid.equals(object(client, relation.namespace(), shadowName).uuid),
                        "Old view UUID was not retained for rollback");
                viewOperation = "EXCHANGE_TABLES";
            }
            var newView = object(client, relation.namespace(), relation.viewName());
            require(newView.comment.equals(oldView.comment) && newView.definition.contains("SQL SECURITY INVOKER")
                    && newView.definition.contains(relation.currentDataName()) && count(client, view) == 2,
                    "Published view lost rows, ownership, invoker security or new binding");
            require(persisted.equals(registry(client, root, relation.schemaRecordId())), "View DDL changed the registry");
            System.out.println("PUBLISHED_VIEW " + viewOperation + " preservedUuid=" + newView.uuid.equals(oldView.uuid));
            report("view-switched", client, relation, root);
            requireWorkerRefusal(config, original.generation());

            var renamed = object(client, relation.dataNamespace(), relation.currentDataName());
            String payload = replacementPayload(persisted, relation, renamed, newView);
            client.execute(schemaMutation(root, relation, persisted, payload) + " SETTINGS mutations_sync=1");
            var current = layout().reviewData(context(config));
            require(current.acknowledged() == 1 && current.receiptTableIdentity().equals(rootReceipt.tableIdentity())
                    && current.relations().getFirst().status() == AnalyticalReceipts.DataLayout.CURRENT,
                    "Updated SCHEMA did not qualify the original native receipt");
            report("registry-updated", client, relation, root);
        }
    }

    private static void recover(PipelineConfig config, Path intentFile) throws Exception {
        AnalyticalReceiptMigration.migrate(config, TARGET, "CLICKHOUSE", null);
        var before = layout().reviewData(context(config));
        var relation = before.relations().getFirst();
        String namespace = relation.namespace();
        String shadowName = "recovery_shadow_items", parkedName = "rehearsed_shadow_items";
        String legacyData = qualified(relation.dataNamespace(), relation.dataName());
        String currentData = qualified(relation.dataNamespace(), relation.currentDataName());
        String published = qualified(namespace, relation.viewName()), shadow = qualified(namespace, shadowName);
        String parked = qualified(namespace, parkedName);
        String rootName = "rm_ch_" + Codec.sha256(config.pipelineId + ":" + TARGET);
        String root = qualified(relation.dataNamespace(), rootName);
        try (var client = new ClickHouseHttpClient(ClickHouseTargetProvider.http(PipelineConfig.analyticalLogin(config.targets.getFirst()), PipelineConfig.legacyAnalyticalOptions(config.targets.getFirst())))) {
            var original = object(client, namespace, relation.viewName());
            var originalSchema = registry(client, root, relation.schemaRecordId());

            // Rehearse the catalog changes without advancing H2. Park the staged view so its UUID can be reserved before replay.
            rename(client, legacyData, currentData);
            var renamed = object(client, relation.dataNamespace(), relation.currentDataName());
            client.execute(replaceOnce(replaceOnce(original.definition, relation.dataName(), relation.currentDataName()),
                    relation.viewName(), shadowName));
            var staged = object(client, namespace, shadowName);
            exchange(client, published, shadow);
            var replacement = object(client, namespace, relation.viewName());
            var retained = object(client, namespace, shadowName);
            require(staged.uuid.equals(replacement.uuid) && original.uuid.equals(retained.uuid), "Exchange UUIDs changed");
            exchange(client, published, shadow);
            rename(client, shadow, parked);
            rename(client, currentData, legacyData);
            require(before.equals(layout().reviewData(context(config))),
                    "Rehearsal did not return to the original plan and checkpoint");

            String newSchema = replacementPayload(originalSchema, relation, renamed, replacement);
            var saved = new ClickHouseDataLayoutRecovery.Intent(ClickHouseDataLayoutRecovery.FORMAT, before, shadowName,
                    staged.uuid, Codec.sha256(renamed.definition), Codec.sha256(staged.definition),
                    Codec.sha256(replacement.definition), Codec.sha256(retained.definition), Codec.sha256(newSchema));
            Files.writeString(intentFile, Codec.encode(saved));
            var intent = ClickHouseDataLayoutRecovery.readIntent(intentFile);
            require(saved.equals(intent), "Saved intent could not be reopened exactly");
            System.out.println("INTENT_SHA256 " + Codec.sha256(Files.readAllBytes(intentFile)));
            state(config, intent, ORIGINAL);

            rename(client, legacyData, currentData);
            state(config, intent, BACKING_RENAMED);
            rename(client, parked, shadow);
            require(count(client, shadow) == 2, "Staged view did not read both rows");
            state(config, intent, SHADOW_CREATED);
            exchange(client, published, shadow);
            require(count(client, published) == 2 && original.comment.equals(replacement.comment), "Published view lost data or ownership");
            state(config, intent, VIEW_EXCHANGED);

            String pending = "SELECT mutation_id FROM system.mutations WHERE database=" + literal(relation.dataNamespace())
                    + " AND table=" + literal(rootName) + " AND is_done=0 LIMIT 1";
            client.execute("SYSTEM STOP MERGES " + root);
            try {
                client.execute(schemaMutation(root, relation, originalSchema, newSchema) + " SETTINGS mutations_sync=0");
                if (client.query(pending).path("data").isEmpty()) {
                    System.out.println("SERVER_DID_NOT_EXPOSE_CONTROLLED_PENDING_MUTATION");
                } else {
                    state(config, intent, MUTATION_PENDING);
                }
            } finally {
                client.execute("SYSTEM START MERGES " + root);
            }
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (!client.query(pending).path("data").isEmpty()) {
                require(System.nanoTime() < deadline, "Background mutation did not complete");
                Thread.sleep(100);
            }
            state(config, intent, SCHEMA_UPDATED);
            require(count(client, published) == 2 && registry(client, root, relation.schemaRecordId()).hash
                    .equals(Codec.sha256(newSchema)), "Published DDL or exact SCHEMA registration changed");
            client.execute("DROP TABLE " + shadow + " SYNC");
            state(config, intent, SHADOW_REMOVED);
        }
    }

    private static void generated(PipelineConfig config, Path sealedIntent, boolean rollback) throws Exception {
        var intent = ClickHouseDataLayoutRecovery.readSealedIntent(sealedIntent);
        var relation = intent.review().relations().getFirst();
        String namespace = relation.namespace(), rootName = "rm_ch_" + Codec.sha256(config.pipelineId + ":" + TARGET);
        String legacyData = qualified(relation.dataNamespace(), relation.dataName());
        String currentData = qualified(relation.dataNamespace(), relation.currentDataName());
        String published = qualified(namespace, relation.viewName()), shadow = qualified(namespace, intent.shadowViewName());
        String root = qualified(relation.dataNamespace(), rootName);
        try (var client = new ClickHouseHttpClient(ClickHouseTargetProvider.http(PipelineConfig.analyticalLogin(config.targets.getFirst()), PipelineConfig.legacyAnalyticalOptions(config.targets.getFirst())));
             var journal = new JdbcJournal(config.existingJournalSettings())) {
            try {
                var unexpected = journal.claim("native-maintenance-probe", 1000);
                journal.release(unexpected);
                throw new AssertionError("Worker acquired the reserved maintenance cut");
            } catch (JdbcJournal.PipelinePaused expected) {
                System.out.println("PASS ordinary Worker claim denied by persisted maintenance");
            }
            require(state(config, intent, ORIGINAL).maintenanceReserved(), "Expected the exact persisted reservation");
            var originalView = object(client, namespace, relation.viewName());
            var originalSchema = registry(client, root, relation.schemaRecordId());
            rename(client, legacyData, currentData);
            require(state(config, intent, BACKING_RENAMED).maintenanceReserved(), "Reservation escaped the backing rename");

            String shadowDefinition = replaceOnce(replaceOnce(originalView.definition, relation.dataName(), relation.currentDataName()),
                    relation.viewName(), intent.shadowViewName());
            String header = "CREATE VIEW " + namespace + "." + intent.shadowViewName();
            if (!shadowDefinition.startsWith(header + " (")) header = "CREATE VIEW " + shadow;
            require(shadowDefinition.startsWith(header + " ("), "Unexpected shadow view definition header");
            client.execute(header + " UUID " + literal(intent.replacementViewUuid()) + shadowDefinition.substring(header.length()));
            require(state(config, intent, SHADOW_CREATED).maintenanceReserved() && count(client, shadow) == 2,
                    "Exact generated view UUID/definition must expose both rows");

            exchange(client, published, shadow);
            require(state(config, intent, VIEW_EXCHANGED).maintenanceReserved() && count(client, published) == 2,
                    "Published view lost data or reservation after the exchange");
            if (rollback) {
                exchange(client, published, shadow);
                client.execute("DROP TABLE " + shadow + " SYNC");
                rename(client, currentData, legacyData);
                require(state(config, intent, ORIGINAL).maintenanceReserved()
                        && originalSchema.equals(registry(client, root, relation.schemaRecordId())) && count(client, published) == 2,
                        "Rollback did not restore the saved original cut");
                return;
            }

            var renamed = object(client, relation.dataNamespace(), relation.currentDataName());
            var replacement = object(client, namespace, relation.viewName());
            String newSchema = replacementPayload(originalSchema, relation, renamed, replacement);
            require(intent.replacementSchemaSha256().equals(Codec.sha256(newSchema)), "Generated SCHEMA payload digest changed");
            String pending = "SELECT mutation_id FROM system.mutations WHERE database=" + literal(relation.dataNamespace())
                    + " AND table=" + literal(rootName) + " AND is_done=0 LIMIT 1";
            client.execute("SYSTEM STOP MERGES " + root);
            try {
                client.execute(schemaMutation(root, relation, originalSchema, newSchema) + " SETTINGS mutations_sync=0");
                require(state(config, intent, MUTATION_PENDING).maintenanceReserved(), "Expected an observable pending mutation");
            } finally {
                client.execute("SYSTEM START MERGES " + root);
            }
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (!client.query(pending).path("data").isEmpty()) {
                require(System.nanoTime() < deadline, "Background mutation did not complete");
                Thread.sleep(100);
            }
            require(state(config, intent, SCHEMA_UPDATED).maintenanceReserved(), "Expected the original maintenance hold");
            client.execute("DROP TABLE " + shadow + " SYNC");
            require(state(config, intent, SHADOW_REMOVED).maintenanceReserved() && count(client, published) == 2,
                    "Cleanup changed the checkpoint, hold or published rows");
        }
    }

    private static ClickHouseDataLayoutRecovery.Report state(PipelineConfig config, ClickHouseDataLayoutRecovery.Intent intent,
                              ClickHouseDataLayoutRecovery.State expected) throws Exception {
        var report = layout().review(context(config), intent);
        System.out.println(Codec.encode(report));
        require(report.state() == expected && report.reason() == null
                && report.checkpointSha256().equals(intent.review().checkpointSha256())
                && report.acknowledged() == 1, "Expected " + expected + " at the saved receipt");
        return report;
    }

    private static String replacementPayload(RegistryState original, AnalyticalReceipts.DataRelation relation,
                                             ObjectState renamed, ObjectState published) {
        var schema = Codec.decode(original.payload, ClickHouseMaterializer.SchemaRecord.class);
        schema.dataName = relation.currentDataName();
        schema.dataUuid = renamed.uuid;
        schema.dataDefinitionHash = Codec.sha256(renamed.definition);
        schema.viewUuid = published.uuid;
        schema.viewDefinitionHash = Codec.sha256(published.definition);
        return Codec.encode(schema);
    }

    private static String schemaMutation(String root, AnalyticalReceipts.DataRelation relation,
                                         RegistryState original, String replacement) {
        return "ALTER TABLE " + root + " UPDATE payload=" + literal(replacement) + ",hash="
                + literal(Codec.sha256(replacement)) + " WHERE kind='SCHEMA' AND id=" + literal(relation.schemaRecordId())
                + " AND hash=" + literal(original.hash);
    }

    private static void rename(ClickHouseHttpClient client, String from, String to) throws Exception {
        client.execute("RENAME TABLE " + from + " TO " + to);
    }

    private static void exchange(ClickHouseHttpClient client, String first, String second) throws Exception {
        client.execute("EXCHANGE TABLES " + first + " AND " + second);
    }

    private static void resume(PipelineConfig config) throws Exception {
        var before = layout().reviewData(context(config));
        var sourceTable = table("items", false);
        var selected = config.targets.getFirst();
        try (var client = new ClickHouseHttpClient(ClickHouseTargetProvider.http(PipelineConfig.analyticalLogin(selected), PipelineConfig.legacyAnalyticalOptions(selected)));
             var journal = new JdbcJournal(config.existingJournalSettings())) {
            var lease = journal.claim("experiment-reopened", 20000);
            var settings = ClickHouseTargetProvider.nativeSettings(config.analyticalSettings(selected, before.generation()));
            try (var publisher = sink(journal, lease, settings)) {
                publisher.activate(lease.epoch);
                publisher.prepare(lease.epoch, sourceTable);
                var tx = transaction(before.generation(), 2, change(sourceTable, "event-2", Change.Operation.INSERT,
                        null, row(3, "after physical rename")));
                require(journal.append(lease, tx) == 2, "Unexpected durable sequence after restart");
                publisher.apply(lease.epoch, 2, tx);
                journal.acknowledge(lease, TARGET, 2);
            } finally {
                journal.release(lease);
            }
            var after = layout().reviewData(context(config));
            var relation = after.relations().getFirst();
            require(after.acknowledged() == 2 && before.acknowledged() == 1 && after.generation().equals(before.generation())
                    && after.receiptTableIdentity().equals(before.receiptTableIdentity())
                    && before.relations().equals(after.relations()) && count(client, qualified(relation.namespace(), relation.viewName())) == 3,
                    "Reopened publisher did not continue through the renamed layout");
            System.out.println("PASS restarted publisher advanced original generation and receipt from 1 to 2");
        }
    }

    private static void requireWorkerRefusal(PipelineConfig config, String generation) throws Exception {
        try (var journal = new JdbcJournal(config.existingJournalSettings())) {
            var lease = journal.claim("interrupted-layout", 20000);
            try (var publisher = sink(journal, lease, ClickHouseTargetProvider.nativeSettings(config.analyticalSettings(config.targets.getFirst(), generation)))) {
                publisher.activate(lease.epoch);
                require(publisher.checkpoint().sequence == 1, "Interrupted publisher checkpoint changed");
                try {
                    publisher.prepare(lease.epoch, table("items", false));
                    throw new AssertionError("Interrupted layout was accepted");
                } catch (IllegalStateException refused) {
                    require("CLICKHOUSE_TABLE_MISSING_REBUILD_REQUIRED".equals(refused.getMessage()), "Unexpected refusal");
                }
            } finally {
                journal.release(lease);
            }
        }
    }

    private static void report(String stage, ClickHouseHttpClient client, AnalyticalReceipts.DataRelation relation,
                               String root) throws Exception {
        var dataBefore = object(client, relation.dataNamespace(), relation.dataName());
        var dataAfter = object(client, relation.dataNamespace(), relation.currentDataName());
        var view = object(client, relation.namespace(), relation.viewName());
        var registry = registry(client, root, relation.schemaRecordId());
        System.out.println(Codec.encode(Map.of("stage", stage, "legacyDataUuid", dataBefore == null ? "absent" : dataBefore.uuid,
                "currentDataUuid", dataAfter == null ? "absent" : dataAfter.uuid, "publishedViewUuid", view.uuid,
                "publishedViewSha256", Codec.sha256(view.definition), "schemaRecordSha256", registry.hash)));
    }

    private static RegistryState registry(ClickHouseHttpClient client, String root, String id) throws Exception {
        var rows = client.query("SELECT DISTINCT hash,payload FROM " + root + " WHERE kind='SCHEMA' AND id="
                + literal(id) + " LIMIT 2").path("data");
        require(rows.size() == 1, "SCHEMA metadata could not be distinguished");
        return new RegistryState(rows.get(0).get(0).asText(), rows.get(0).get(1).asText());
    }

    private static ObjectState object(ClickHouseHttpClient client, String database, String name) throws Exception {
        var rows = client.query("SELECT toString(uuid),comment,create_table_query FROM system.tables WHERE database="
                + literal(database) + " AND name=" + literal(name)).path("data");
        if (rows.isEmpty()) return null;
        require(rows.size() == 1, "Catalog name could not be distinguished");
        JsonNode row = rows.get(0);
        return new ObjectState(row.get(0).asText(), row.get(1).asText(), row.get(2).asText());
    }

    private static void expectReadFailure(ClickHouseHttpClient client, String view) throws Exception {
        try {
            count(client, view);
            throw new AssertionError("View still accessible after the old binding disappeared");
        } catch (SyncFailure failure) {
            System.out.println("Unrewired view read refused with " + failure.code);
        }
    }

    private static int count(ClickHouseHttpClient client, String table) throws Exception {
        return client.query("SELECT count() FROM " + table).path("data").get(0).get(0).asInt();
    }

    private static String qualified(String namespace, String name) {
        return q(namespace) + "." + q(name);
    }

    private static String replaceOnce(String text, String old, String replacement) {
        int index = text.indexOf(old);
        require(index >= 0 && index == text.lastIndexOf(old), "Catalog token is ambiguous");
        return text.substring(0, index) + replacement + text.substring(index + old.length());
    }
}
