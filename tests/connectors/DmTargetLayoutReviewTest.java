package io.github.rivomesh.cdc;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;

import static io.github.rivomesh.cdc.ReceiptLayoutReview.*;
import static org.junit.jupiter.api.Assertions.*;

final class DmTargetLayoutReviewTest {
    private static final ReceiptLayoutReview REVIEW = new ReceiptLayoutReview("DM");
    private static final Scope SCOPE = new Scope("8.1.4.80", "pipeline", "dm", "receipt", "business", "a".repeat(64));
    private static final ObjectIds IDS = new ObjectIds(128, 135, 126);
    private static final OriginalCut CUT = new OriginalCut("stable-generation", 7, "1", "b".repeat(64), "c".repeat(64));
    private static final Plan PLAN = new Plan(1, SCOPE, IDS, CUT);

    @Test
    void identifiesEachExactPrefixFromTheOriginalObservation() {
        assertEquals(PLAN, Codec.decode(Codec.encode(PLAN), Plan.class));
        assertStage("ORIGINAL_LAYOUT", 0, false, false, false);
        assertStage("SNAPSHOT_RECEIPT_RENAMED", 1, true, false, false);
        assertStage("OWNERSHIP_RENAMED", 2, true, true, false);
        assertStage("CURRENT_LAYOUT", 3, true, true, true);
    }

    @Test
    void rejectsRecreatedObjectsEvenWhenNamesAndReceiptMatch() {
        refuse("PLAN_OBJECT_MISMATCH", SCOPE, new Layout(new ObjectIds(9000, 135, 126), true, false, false), CUT);
    }

    @Test
    void rejectsForeignConfigurationAndScope() {
        var otherSchema = new Scope(SCOPE.version(), SCOPE.pipelineId(), SCOPE.targetId(), SCOPE.metadataSchema(),
                "foreign_business", SCOPE.configurationSha256());
        var otherConnection = new Scope(SCOPE.version(), SCOPE.pipelineId(), SCOPE.targetId(), SCOPE.metadataSchema(),
                SCOPE.businessSchema(), "d".repeat(64));
        refuse("PLAN_SCOPE_MISMATCH", otherSchema, partial(), CUT);
        refuse("PLAN_SCOPE_MISMATCH", otherConnection, partial(), CUT);
    }

    @Test
    void rejectsChangedAcknowledgmentReceiptAndJournalEvenAtTheSameObservedStage() {
        refuse("PLAN_CUT_MISMATCH", SCOPE, partial(),
                new OriginalCut(CUT.generation(), 8, CUT.ddlAutoCommit(), CUT.receiptSha256(), CUT.journalSha256()));
        refuse("PLAN_CUT_MISMATCH", SCOPE, partial(),
                new OriginalCut(CUT.generation(), 7, CUT.ddlAutoCommit(), "d".repeat(64), CUT.journalSha256()));
        refuse("PLAN_CUT_MISMATCH", SCOPE, partial(),
                new OriginalCut(CUT.generation(), 7, CUT.ddlAutoCommit(), CUT.receiptSha256(), "e".repeat(64)));
        refuse("PLAN_CUT_MISMATCH", SCOPE, partial(),
                new OriginalCut(CUT.generation(), 7, "0", CUT.receiptSha256(), CUT.journalSha256()));
    }

    @Test
    void rejectsOutOfOrderRenamesAndInvalidPlans() {
        for (var layout : new Layout[]{new Layout(IDS, false, true, false), new Layout(IDS, true, false, true),
                new Layout(IDS, false, false, true), new Layout(IDS, false, true, true)}) {
            refuse("PLAN_RENAME_ORDER_MISMATCH", SCOPE, layout, CUT);
        }
        var invalid = new Plan(2, SCOPE, IDS, CUT);
        assertEquals("DM_TARGET_REVIEW_PLAN_INVALID", assertThrows(IllegalStateException.class,
                () -> REVIEW.classify(invalid, SCOPE, partial(), review("MIXED"), CUT)).getMessage());
    }

    @Test
    void readsOnlyOneBoundedStrictPlan(@TempDir Path directory) throws Exception {
        Path planFile = directory.resolve("dm-plan.json");
        String valid = Codec.encode(PLAN);
        assertEquals(PLAN, REVIEW.readPlan(Files.writeString(planFile, valid)));
        for (String invalid : new String[]{valid + " null", valid + " ".repeat(8192), "null",
                valid.substring(0, valid.length() - 1) + ",\"version\":1}",
                valid.replaceFirst("\"version\":1", "\"version\":1.5")}) {
            assertEquals("DM_TARGET_REVIEW_PLAN_INVALID", assertThrows(IllegalStateException.class,
                    () -> REVIEW.readPlan(Files.writeString(planFile, invalid))).getMessage());
        }
    }

    private static Layout partial() {
        return new Layout(IDS, true, false, false);
    }

    private static void assertStage(String stage, int count, boolean snapshot, boolean ownership, boolean job) {
        var layout = new Layout(IDS, snapshot, ownership, job);
        String kind = count == 0 ? "LEGACY" : count == 3 ? "CURRENT" : "MIXED";
        var observed = REVIEW.classify(PLAN, SCOPE, layout, review(kind), CUT);
        assertEquals(stage, observed.stage());
        assertEquals(count, observed.renamedObjects());
        assertEquals(kind, observed.review().layout());
    }

    private static void refuse(String code, Scope scope, Layout layout, OriginalCut cut) {
        assertEquals("DM_TARGET_REVIEW_" + code, assertThrows(IllegalStateException.class,
                () -> REVIEW.classify(PLAN, scope, layout, review("MIXED"), cut)).getMessage());
    }

    private static Review review(String layout) {
        return new Review(SCOPE.version(), layout, CUT.generation(), CUT.acknowledged(), 2, 2,
                CUT.ddlAutoCommit(), CUT.receiptSha256());
    }
}
