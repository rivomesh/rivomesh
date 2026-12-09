package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Map;

import static io.github.rivomesh.cdc.DmTargetLayoutReviewNative.*;

/** Exercises a disposable DM database with independent processes after each committed rename. */
public final class DmTargetLayoutRestartNative {
    private static final List<String> STAGES = List.of(
            "ORIGINAL_LAYOUT", "SNAPSHOT_RECEIPT_RENAMED", "OWNERSHIP_RENAMED", "CURRENT_LAYOUT");
    private static final List<String> FORWARD = List.of(
            "ALTER TABLE " + CONTROL + ".\"rm3_sink_table\" RENAME TO \"rm_sink_table\"",
            "ALTER TABLE " + BUSINESS + ".\"_rivomesh_owner_v3\" RENAME TO \"_rivomesh_owner\"",
            "ALTER TABLE " + RECEIPT + " RENAME TO \"rm_sink_job\"");
    private static final List<String> REVERSE = List.of(
            "ALTER TABLE " + CONTROL + ".\"rm_sink_table\" RENAME TO \"rm3_sink_table\"",
            "ALTER TABLE " + BUSINESS + ".\"_rivomesh_owner\" RENAME TO \"_rivomesh_owner_v3\"",
            "ALTER TABLE " + CONTROL + ".\"rm_sink_job\" RENAME TO \"rm3_sink_job\"");

    private DmTargetLayoutRestartNative() {}

    public static void main(String[] args) throws Exception {
        require(args.length >= 2 && args.length <= 3, "Expected fixture phase, state directory and optional stage");
        String url = System.getenv("DM_LAYOUT_URL");
        require(url != null && url.matches("jdbc:dm://127\\.0\\.0\\.1:[0-9]{1,5}"), "Disposable loopback DM endpoint required");
        Path state = Path.of(args[1]);
        var config = config(state.resolve("journal").toString());
        Path storedPlan = state.resolve("plan.json");
        Path snapshotId = state.resolve("snapshot-id");
        if ("initialize".equals(args[0])) {
            require(args.length == 2, "Unexpected initialize arguments");
            durableWrite(snapshotId, initializeLegacy(config));
            durableWrite(storedPlan, Codec.encode(new ReceiptLayoutReview("DM").plan(config, "dm")));
            return;
        }
        var plan = new ReceiptLayoutReview("DM").readPlan(storedPlan);
        switch (args[0]) {
            case "observe" -> observe(config, plan, checkedStage(args));
            case "rename" -> renameAndHalt(config, plan, checkedStage(args));
            case "restore-and-resume" -> restoreAndResume(config, plan, Files.readString(snapshotId));
            default -> throw new IllegalArgumentException("Unsupported fixture phase");
        }
    }

    private static void observe(PipelineConfig config, ReceiptLayoutReview.Plan plan, int count) throws Exception {
        var observation = verifyObservation(config, plan, STAGES.get(count), count);
        boolean mixed = count == 1 || count == 2;
        if (mixed) refuses(config, "MIXED_LAYOUT");
        if (count == 1) {
            var original = plan.objects();
            var wrong = new ReceiptLayoutReview.ObjectIds(original.snapshotReceipt() + 1, original.ownership(), original.jobReceipt());
            requireRefusal(config, new ReceiptLayoutReview.Plan(plan.version(), plan.scope(), wrong, plan.cut()),
                    "PLAN_OBJECT_MISMATCH");
            var scope = plan.scope();
            var foreign = new ReceiptLayoutReview.Scope(scope.version(), scope.pipelineId(), scope.targetId(),
                    scope.metadataSchema(), scope.businessSchema() + "_WRONG", scope.configurationSha256());
            requireRefusal(config, new ReceiptLayoutReview.Plan(plan.version(), foreign, original, plan.cut()),
                    "PLAN_SCOPE_MISMATCH");
            var cut = plan.cut();
            var changed = new ReceiptLayoutReview.OriginalCut(cut.generation(), cut.acknowledged(), cut.ddlAutoCommit(),
                    Codec.sha256(cut.receiptSha256()), cut.journalSha256());
            requireRefusal(config, new ReceiptLayoutReview.Plan(plan.version(), scope, original, changed),
                    "PLAN_CUT_MISMATCH");
        }
        System.out.println(Codec.encode(Map.of("pid", ProcessHandle.current().pid(), "observation", observation,
                "defaultMixedLayoutRefusal", mixed, "adversarialPlanRefusals", count == 1)));
    }

    private static void renameAndHalt(PipelineConfig config, ReceiptLayoutReview.Plan plan, int count) throws Exception {
        require(count > 0, "Select a completed rename stage from 1 to 3");
        verifyObservation(config, plan, STAGES.get(count - 1), count - 1);
        var settings = config.targetSettings(config.targets.getFirst(), GENERATION);
        var db = connect(settings);
        var ddl = db.createStatement();
        ddl.setQueryTimeout(5);
        ddl.execute(FORWARD.get(count - 1));
        // Exit between the server acknowledgement and any JDBC close or observer report.
        Runtime.getRuntime().halt(87);
    }

    private static void restoreAndResume(PipelineConfig config, ReceiptLayoutReview.Plan plan, String snapshotId)
            throws Exception {
        verifyObservation(config, plan, STAGES.getLast(), 3);
        var settings = config.targetSettings(config.targets.getFirst(), GENERATION);
        for (int index = REVERSE.size() - 1; index >= 0; index--) {
            execute(settings, REVERSE.get(index));
            verifyObservation(config, plan, STAGES.get(index), index);
        }
        resume(config, snapshotId);
        var resumed = new ReceiptLayoutReview("DM").review(config, "dm");
        require(resumed.acknowledged() == 2 && "LEGACY".equals(resumed.layout()), "Worker must advance the original receipt");
        requireStalePlan(config, plan);
        System.out.println(Codec.encode(Map.of("pid", ProcessHandle.current().pid(), "resumed", resumed,
                "retainedSnapshot", true, "retainedSourcePosition", true, "stalePlanRefused", true)));
    }

    private static void requireRefusal(PipelineConfig config, ReceiptLayoutReview.Plan plan, String code) throws Exception {
        try {
            new ReceiptLayoutReview("DM").observe(config, "dm", plan);
        } catch (IllegalStateException refused) {
            require(("DM_TARGET_REVIEW_" + code).equals(refused.getMessage()), "Unexpected refusal " + refused.getMessage());
            return;
        }
        throw new AssertionError("Expected refusal " + code);
    }

    private static int checkedStage(String[] args) {
        require(args.length == 3, "Expected rename stage");
        int stage = Integer.parseInt(args[2]);
        require(stage >= 0 && stage < STAGES.size(), "Invalid stage");
        return stage;
    }

    private static void durableWrite(Path path, String content) throws Exception {
        Files.writeString(path, content, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE, StandardOpenOption.SYNC);
    }
}
