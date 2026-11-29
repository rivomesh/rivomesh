package io.github.rivomesh.cdc;

import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.PipelineSinks;
import io.github.rivomesh.TargetOwnership;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static io.github.rivomesh.cdc.DmTargetLayoutReviewNative.*;

/** Exercises the packaged writer against a disposable local DM instance. */
public final class DmTargetFreshLayoutNative {
    private static final String CONTROL = "DM_FRESH_SYS_CONTROL";
    private static final String BUSINESS = "DM_FRESH_SYS_DATA";

    private DmTargetFreshLayoutNative() {}

    public static void main(String[] args) throws Exception {
        Path state = Path.of(args[1]);
        var task = config(state.resolve("journal").toString());
        var target = task.targets.getFirst();
        target.metadataSchema = CONTROL;
        target.mappings = Map.of("origin", BUSINESS);
        var settings = task.targetSettings(target, GENERATION);
        if ("prepare".equals(args[0])) {
            try (var db = connect(settings)) {
                JdbcSink.checkReceiptLayout(db, settings);
                require(!DmProfile.schemaExists(db, CONTROL), "Preview created a management schema");
            }
            String snapshot = initialize(task);
            Files.writeString(state.resolve("snapshot"), snapshot);
            verify(settings, 1);
            var limited = config(state.resolve("limited").toString());
            limited.pipelineId = "dm-owner-fresh-fixture";
            var destination = limited.targets.getFirst();
            String role = "DM_FRESH_OWNER";
            String password = System.getenv("DM_LAYOUT_PASSWORD");
            execute(settings, "CREATE USER " + role + " IDENTIFIED BY \"" + password + "\"");
            execute(settings, "GRANT CREATE SESSION, CREATE TABLE TO " + role);
            execute(settings, "GRANT VTI TO " + role);
            execute(settings, "CREATE SCHEMA DM_FRESH_CONTROL AUTHORIZATION " + role);
            execute(settings, "CREATE SCHEMA DM_FRESH_DATA AUTHORIZATION " + role);
            destination.username = role;
            destination.metadataSchema = "DM_FRESH_CONTROL";
            destination.mappings = Map.of("origin", "DM_FRESH_DATA");
            try (var db = JdbcConnections.open(settings.driver, settings.url, role, password)) {
                var ordinary = limited.targetSettings(destination, GENERATION);
                JdbcSink.checkReceiptLayout(db, ordinary);
                try (var sink = new JdbcSink(ordinary)) {
                    require(sink.checkpoint().sequence == 0, "Ordinary owner cannot initialize the current layout");
                }
            }
            System.out.println(Codec.encode(Map.of("status", "PASS", "originalReceipt", 1, "ownedSchemas", true)));
            return;
        }
        if (!"resume".equals(args[0])) throw new IllegalArgumentException("Expected prepare or resume");
        verify(settings, 1);
        resume(task, Files.readString(state.resolve("snapshot")));
        verify(settings, 2);
        execute(settings, "CREATE TABLE " + BUSINESS + ".\"_rivomesh_owner_v3\" (id INT)");
        expectRefusal(settings);
        execute(settings, "DROP TABLE " + BUSINESS + ".\"_rivomesh_owner_v3\"");
        execute(settings, "ALTER TABLE " + CONTROL + ".\"rm_sink_table\" RENAME TO \"archived_snapshots\"");
        expectRefusal(settings);
        execute(settings, "ALTER TABLE " + CONTROL + ".\"archived_snapshots\" RENAME TO \"rm_sink_table\"");
        verify(settings, 2);
        verifyRetainedReceiptRequired(task, settings);
        System.out.println(Codec.encode(Map.of("status", "PASS", "resumedReceipt", 2, "names", List.of(
                "rm_sink_job", "rm_sink_table", TargetOwnership.CURRENT_TABLE), "refused",
                List.of("mixed ownership", "missing snapshot relation after a receipt", "replacement after all target metadata is lost"))));
    }

    private static void verifyRetainedReceiptRequired(PipelineConfig task, JdbcSink.Settings settings) throws Exception {
        execute(settings, "ALTER TABLE " + CONTROL + ".\"rm_sink_job\" RENAME TO \"archived_job\"");
        execute(settings, "ALTER TABLE " + CONTROL + ".\"rm_sink_table\" RENAME TO \"archived_snapshots\"");
        execute(settings, "ALTER TABLE " + BUSINESS + ".\"_rivomesh_owner\" RENAME TO \"archived_owner\"");
        try (var journal = new JdbcJournal(task.existingJournalSettings())) {
            require(journal.hasTargetSnapshotReceipt(settings.id), "Expected persisted snapshot proof");
            for (long acknowledged : List.of(0L, 2L)) {
                try (var ignored = PipelineSinks.open(task, task.targets.getFirst(), GENERATION, journal, null, acknowledged)) {
                    throw new AssertionError("Lost target checkpoint was recreated");
                } catch (java.sql.SQLException missing) {
                    try (var db = connect(settings)) {
                        require(!DmProfile.tableExists(db, CONTROL, "rm_sink_job"), "Rejection created an empty target receipt");
                    }
                }
            }
        }
        execute(settings, "ALTER TABLE " + BUSINESS + ".\"archived_owner\" RENAME TO \"_rivomesh_owner\"");
        execute(settings, "ALTER TABLE " + CONTROL + ".\"archived_snapshots\" RENAME TO \"rm_sink_table\"");
        execute(settings, "ALTER TABLE " + CONTROL + ".\"archived_job\" RENAME TO \"rm_sink_job\"");
        verify(settings, 2);
    }

    private static void verify(JdbcSink.Settings settings, long sequence) throws Exception {
        try (var db = connect(settings); var sink = JdbcSink.existing(settings)) {
            require(DmProfile.tableExists(db, CONTROL, "rm_sink_job") && DmProfile.tableExists(db, CONTROL, "rm_sink_table"),
                    "Current receipts are missing");
            require(DmProfile.tableExists(db, BUSINESS, TargetOwnership.CURRENT_TABLE), "Current ownership is missing");
            require(!DmProfile.tableExists(db, CONTROL, "rm3_sink_job") && !DmProfile.tableExists(db, CONTROL, "rm3_sink_table")
                    && !DmProfile.tableExists(db, BUSINESS, TargetOwnership.TABLE), "Unexpected legacy names");
            require(sink.checkpoint().sequence == sequence, "Unexpected native checkpoint");
        }
    }

    private static void expectRefusal(JdbcSink.Settings settings) throws Exception {
        try (var ignored = new JdbcSink(settings)) {
            throw new AssertionError("An ambiguous or incomplete DM layout was reopened");
        } catch (IllegalStateException refused) {
            require("DM_TARGET_LAYOUT_REVIEW_REQUIRED".equals(refused.getMessage()), refused.getMessage());
        }
    }
}
