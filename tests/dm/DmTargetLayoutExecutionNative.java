package io.github.rivomesh.cdc;

import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.Sql;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.Map;

/** Stops an actual packaged recovery at each durable boundary, then observes the same native cut. */
public final class DmTargetLayoutExecutionNative {
    private DmTargetLayoutExecutionNative() { }

    public static void main(String[] args) throws Exception {
        var config = PipelineConfig.load(Path.of(args[1]));
        var target = config.targets.getFirst();
        var settings = config.targetSettings(target, null);
        if (!settings.url.matches("jdbc:dm://127\\.0\\.0\\.1:[0-9]{1,5}")
                || !settings.pipelineId.equals("dm-layout-exec") || !settings.metadataSchema.equals("DM_EXEC_CONTROL"))
            throw new IllegalArgumentException("Dedicated disposable fixture required");
        switch (args[0]) {
            case "halt" -> new ReceiptLayoutExecution("DM").apply(config, target.id, Path.of(args[2]), args[3], true, step -> {
                if (step.name().equals(args[4])) Runtime.getRuntime().halt(87);
            });
            case "probe" -> observe(config, settings);
            case "gate" -> gate(config);
            case "reset" -> {
                try (var db = connect(settings); var sql = db.createStatement()) {
                    for (var namespace : new String[]{"DM_EXEC_CONTROL", "DM_EXEC_BUSINESS"})
                        if (DmProfile.schemaExists(db, namespace)) sql.execute("DROP SCHEMA " + namespace + " CASCADE");
                }
            }
            case "writer" -> {
                try (var journal = new JdbcJournal(config.existingJournalSettings())) {
                    settings.generation = (String) journal.status().get("generation");
                    try (var sink = JdbcSink.existing(settings)) { System.out.println(sink.checkpoint().sequence); }
                }
            }
            case "journal-generation" -> {
                try (var journal = new JdbcJournal(config.existingJournalSettings()); var db = journal.connect()) {
                    var current = journal.readJob(db).get("generation");
                    if (JdbcJournal.execute(db, "UPDATE " + journal.table("job") + " SET generation=? WHERE pipeline_id=?",
                            args[2], config.pipelineId) != 1) throw new AssertionError("Fixture journal was not changed");
                    System.out.println(current);
                }
            }
            case "business-object" -> {
                try (var db = connect(settings); var sql = db.createStatement()) {
                    String original = "DM_EXEC_BUSINESS.\"items\"";
                    String saved = "DM_EXEC_BUSINESS.\"fixture_business_saved\"";
                    if (args[2].equals("replace")) {
                        sql.execute("ALTER TABLE " + original + " RENAME TO \"fixture_business_saved\"");
                        sql.execute("CREATE TABLE " + original + " (\"id\" BIGINT PRIMARY KEY,\"code\" BIGINT NOT NULL)");
                        sql.execute("INSERT INTO " + original + " SELECT * FROM " + saved);
                    } else if (args[2].equals("restore")) {
                        sql.execute("DROP TABLE " + original);
                        sql.execute("ALTER TABLE " + saved + " RENAME TO \"items\"");
                    } else throw new IllegalArgumentException("Unexpected business object operation");
                }
            }
            case "native-restart-marker" -> {
                try (var db = connect(settings); var sql = db.createStatement()) {
                    if (args[2].equals("hide")) sql.execute("ALTER TABLE DM_EXEC_CONTROL.\"rm_dm_layout_migration\" RENAME TO \"fixture_marker_hidden\"");
                    else if (args[2].equals("show")) sql.execute("ALTER TABLE DM_EXEC_CONTROL.\"fixture_marker_hidden\" RENAME TO \"rm_dm_layout_migration\"");
                    else throw new IllegalArgumentException("Unexpected marker operation");
                }
            }
            default -> throw new IllegalArgumentException("Unknown fixture operation");
        }
    }

    private static void observe(PipelineConfig config, JdbcSink.Settings settings) throws Exception {
        Map<String, Object> facts = new LinkedHashMap<>();
        try (var journal = new JdbcJournal(config.existingJournalSettings()); var db = connect(settings)) {
            var status = journal.status();
            facts.put("state", status.get("run_state"));
            facts.put("errorCode", status.get("errorCode"));
            facts.put("journalEpoch", status.get("epoch"));
            facts.put("sourceSequence", status.get("lastSequence"));
            facts.put("normalizedSequence", status.get("normalizedSequence"));
            facts.put("owner", status.get("owner"));
            facts.put("capturedHash", journal.captured() == null ? null : Codec.sha256(Codec.encode(journal.captured())));
            if (journal.subscriptions().size() == 1) facts.put("ack", journal.subscriptions().getFirst().acknowledged);
            var marker = new ReceiptLayoutCertificate("DM").read(db, settings.metadataSchema);
            facts.put("marker", marker == null ? null : marker.phase());
            var ownerSchema = "DM_EXEC_BUSINESS";
            boolean ownership = DmProfile.tableExists(db, ownerSchema, "_rivomesh_owner");
            boolean receipts = DmProfile.tableExists(db, settings.metadataSchema, "rm_sink_job");
            boolean snapshot = DmProfile.tableExists(db, settings.metadataSchema, "rm_sink_table");
            facts.put("stage", receipts ? 3 : ownership ? 2 : snapshot ? 1 : 0);
            String receipt = Sql.pg(settings.metadataSchema) + "." + Sql.pg(receipts ? "rm_sink_job" : "rm3_sink_job");
            try (var sql = db.createStatement(); var result = sql.executeQuery("SELECT stream_seq,transaction_id,transaction_hash,epoch FROM " + receipt)) {
                if (result.next()) {
                    facts.put("targetSequence", result.getLong(1));
                    facts.put("targetId", result.getString(2));
                    facts.put("targetHash", result.getString(3));
                    facts.put("targetEpoch", result.getLong(4));
                }
            }
            String snapshots = Sql.pg(settings.metadataSchema) + "." + Sql.pg(snapshot ? "rm_sink_table" : "rm3_sink_table");
            try (var sql = db.createStatement(); var result = sql.executeQuery("SELECT snapshot_id,snapshot_state FROM " + snapshots)) {
                if (result.next()) {
                    facts.put("snapshotId", result.getString(1));
                    facts.put("snapshotState", result.getString(2));
                }
            }
            try (var sql = db.createStatement(); var result = sql.executeQuery("SELECT COUNT(*),SUM(\"code\") FROM DM_EXEC_BUSINESS.\"items\"")) {
                if (result.next()) {
                    facts.put("rows", result.getLong(1));
                    facts.put("sum", result.getLong(2));
                }
            }
            System.out.println(Codec.encode(facts));
        }
    }

    private static void gate(PipelineConfig config) throws Exception {
        try (var journal = new JdbcJournal(config.existingJournalSettings())) {
            try {
                journal.claim("disallowed-during-dm-migration", 1000, config.fingerprint());
                throw new AssertionError("Worker claimed the maintenance job");
            } catch (JdbcJournal.PipelinePaused expected) { }
            try {
                journal.pausePipeline();
                throw new AssertionError("Pause displaced the migration");
            } catch (IllegalStateException expected) {
                if (!"DM_TARGET_MIGRATION_ACTIVE".equals(expected.getMessage())) throw expected;
            }
            try {
                journal.resumePipeline(1);
                throw new AssertionError("Resume released the migration");
            } catch (IllegalStateException expected) {
                if (!"DM_TARGET_MIGRATION_ACTIVE".equals(expected.getMessage())) throw expected;
            }
        }
    }

    private static Connection connect(JdbcSink.Settings settings) throws SQLException {
        return JdbcConnections.open(settings.driver, settings.url, settings.username, settings.password);
    }
}

/** Runs with the original released app only, against a still-legacy but epoch-parked target. */
final class DmLegacyEpochProbe {
    public static void main(String[] args) throws Exception {
        var config = PipelineConfig.load(Path.of(args[0]));
        try (var journal = new JdbcJournal(config.existingJournalSettings())) {
            var settings = config.targetSettings(config.targets.getFirst(), (String) journal.status().get("generation"));
            try (var sink = JdbcSink.existing(settings)) {
                sink.activate(Long.parseLong(args[1]));
                throw new AssertionError("The prior target writer epoch still activates");
            } catch (IllegalStateException fenced) {
                if (!"SINK_FENCED".equals(fenced.getMessage())) throw fenced;
                System.out.println("STALE_TARGET_EPOCH_FENCED");
            }
        }
    }
}
