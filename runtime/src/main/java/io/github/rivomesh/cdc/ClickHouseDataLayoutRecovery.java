package io.github.rivomesh.cdc;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.WRITE;
import static io.github.rivomesh.cdc.AnalyticalReceiptMigration.DataLayout.VIEW_AND_METADATA_PLAN_REQUIRED;

/** Classifies the observed state of one stopped Atomic ClickHouse relation from a saved intent. */
public final class ClickHouseDataLayoutRecovery {
    public static final String FORMAT = "CLICKHOUSE_ATOMIC_DATA_RECOVERY_V1";
    private static final String SEAL_FORMAT = "CLICKHOUSE_ATOMIC_DATA_RECOVERY_SEAL_V1";
    private static final int MAXIMUM_INTENT_BYTES = 64 * 1024;
    private static final String INVALID = "CLICKHOUSE_DATA_RECOVERY_INTENT_INVALID";

    private ClickHouseDataLayoutRecovery() {}

    public record Intent(String format, AnalyticalReceiptMigration.DataReview review,
                         String shadowViewName, String replacementViewUuid, String renamedDataDefinitionSha256,
                         String stagedViewDefinitionSha256, String publishedReplacementDefinitionSha256,
                         String retainedViewDefinitionSha256, String replacementSchemaSha256) {}

    private record Seal(String format, String intentSha256, Intent intent) {}

    public enum State {
        ORIGINAL, BACKING_RENAMED, SHADOW_CREATED, VIEW_EXCHANGED, MUTATION_PENDING, SCHEMA_UPDATED,
        SHADOW_REMOVED, INCOMPATIBLE
    }

    public record ObjectIdentity(String engine, String uuid, String definitionSha256) {}

    public record Observation(ObjectIdentity originalData, ObjectIdentity renamedData, ObjectIdentity publishedView,
                              ObjectIdentity shadowView, List<String> schemaHashes, boolean pendingMutation) {}

    public record Report(String target, String generation, long acknowledged, String receiptTableIdentity,
                         String planSha256, String checkpointSha256, String intentSha256, State state, String reason,
                         Observation observed, boolean maintenanceReserved) {
        Report withMaintenance(boolean reserved) {
            return new Report(target, generation, acknowledged, receiptTableIdentity, planSha256, checkpointSha256,
                    intentSha256, state, reason, observed, reserved);
        }
    }

    public static Intent readIntent(Path file) throws IOException {
        return readIntent(file, false);
    }

    static Intent readSealedIntent(Path file) throws IOException {
        return readIntent(file, true);
    }

    private static Intent readIntent(Path file, boolean requireSeal) throws IOException {
        try (var input = Files.newInputStream(file)) {
            byte[] json = input.readNBytes(MAXIMUM_INTENT_BYTES + 1);
            if (json.length > MAXIMUM_INTENT_BYTES) throw invalid();
            JsonNode document = Codec.JSON.readerFor(JsonNode.class).with(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                    .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readValue(json);
            if (!document.isObject()) throw invalid();
            if (SEAL_FORMAT.equals(document.path("format").asText())) {
                var seal = Codec.JSON.treeToValue(document, Seal.class);
                if (!intentDigest(seal.intent()).equals(seal.intentSha256())) throw invalid();
                return seal.intent();
            }
            if (requireSeal) throw new IllegalArgumentException("CLICKHOUSE_DATA_RECOVERY_SEAL_REQUIRED");
            var intent = Codec.JSON.treeToValue(document, Intent.class);
            validate(intent);
            return intent;
        }
    }

    static String intentDigest(Intent intent) {
        validate(intent);
        return Codec.sha256(Codec.encode(intent));
    }

    static void writeSeal(Path path, Intent intent, String approvedDigest) throws IOException {
        byte[] bytes = Codec.JSON.writeValueAsBytes(new Seal(SEAL_FORMAT, approvedDigest, intent));
        if (bytes.length > MAXIMUM_INTENT_BYTES) throw invalid();
        Path destination = path.toAbsolutePath().normalize();
        Path parent = destination.getParent();
        if (parent == null) throw new IOException("CLICKHOUSE_DATA_RECOVERY_SEAL_PATH_INVALID");
        try (var directory = FileChannel.open(parent, READ)) {
            Path temp = Files.createTempFile(parent, ".rivomesh-clickhouse-intent-", ".tmp");
            try {
                try (var file = FileChannel.open(temp, WRITE)) {
                    var buffer = ByteBuffer.wrap(bytes);
                    while (buffer.hasRemaining()) file.write(buffer);
                    file.force(true);
                }
                // A hard link publishes the complete file atomically and fails if the destination already exists.
                try {
                    Files.createLink(destination, temp);
                } catch (FileAlreadyExistsException exists) {
                    throw new IOException("CLICKHOUSE_DATA_RECOVERY_SEAL_ALREADY_EXISTS", exists);
                }
                try {
                    Files.delete(temp);
                    directory.force(true);
                } catch (IOException | UnsupportedOperationException failure) {
                    throw new IOException("CLICKHOUSE_DATA_RECOVERY_SEAL_DURABILITY_UNCONFIRMED", failure);
                }
            } finally {
                Files.deleteIfExists(temp);
            }
        }
    }

    static AnalyticalReceiptMigration.DataRelation validate(Intent intent) {
        if (intent == null || !FORMAT.equals(intent.format()) || intent.review() == null) throw invalid();
        var review = intent.review();
        if (!AnalyticalReceiptMigration.CLICKHOUSE_DATA_PLAN_FORMAT.equals(review.planFormat())
                || !hash(review.checkpointSha256()) || !hash(review.planSha256())
                || !uuid(review.receiptTableIdentity()) || review.relations() == null || review.relations().size() != 1
                || !review.planSha256().equals(AnalyticalReceiptMigration.dataPlanDigest(review.checkpointSha256(), review.relations())))
            throw invalid();
        var relation = review.relations().getFirst();
        if (relation == null || relation.status() != VIEW_AND_METADATA_PLAN_REQUIRED || relation.collision() != null
                || relation.namespace() == null || relation.dataNamespace() == null || relation.viewName() == null
                || relation.currentDataName() == null || !relation.currentDataName().matches("rm_data_[a-f0-9]{64}")
                || !AnalyticalReceiptMigration.legacyDataName(relation.currentDataName()).equals(relation.dataName())
                || !hash(relation.schemaRecordId()) || !hash(relation.schemaRecordSha256())
                || !hash(relation.dataDefinitionSha256()) || !hash(relation.viewDefinitionSha256())
                || !hash(relation.plannedViewQuerySha256()) || !uuid(relation.dataIdentity()) || !uuid(relation.viewIdentity())
                || intent.shadowViewName() == null || !intent.shadowViewName().matches("[A-Za-z_][A-Za-z0-9_]{0,127}")
                || relation.viewName().equals(intent.shadowViewName()) || !uuid(intent.replacementViewUuid())
                || intent.replacementViewUuid().equals(relation.viewIdentity())
                || intent.replacementViewUuid().equals(relation.dataIdentity())
                || !hash(intent.renamedDataDefinitionSha256()) || !hash(intent.stagedViewDefinitionSha256())
                || !hash(intent.publishedReplacementDefinitionSha256()) || !hash(intent.retainedViewDefinitionSha256())
                || !hash(intent.replacementSchemaSha256()) || relation.schemaRecordSha256().equals(intent.replacementSchemaSha256()))
            throw invalid();
        return relation;
    }

    static Report report(Intent intent, String target, String generation, long acknowledged, String identity,
                         String checkpoint, Observation observation) {
        var review = intent.review();
        String reason = null;
        State state = State.INCOMPATIBLE;
        if (!target.equals(review.target()) || !generation.equals(review.generation()) || acknowledged != review.acknowledged()
                || !identity.equals(review.receiptTableIdentity()) || !checkpoint.equals(review.checkpointSha256())) {
            reason = "CHECKPOINT_CHANGED";
        } else if (observation == null) {
            reason = "CATALOG_CHANGED_DURING_REVIEW";
        } else {
            state = classify(intent, review.relations().getFirst(), observation);
            if (state == State.INCOMPATIBLE) reason = "UNRECOGNIZED_CATALOG_OR_SCHEMA";
        }
        return new Report(target, generation, acknowledged, identity, review.planSha256(), checkpoint,
                intentDigest(intent), state, reason, observation, false);
    }

    private static State classify(Intent intent, AnalyticalReceiptMigration.DataRelation relation, Observation observed) {
        var originalData = new ObjectIdentity("ReplacingMergeTree", relation.dataIdentity(), relation.dataDefinitionSha256());
        var renamedData = new ObjectIdentity("ReplacingMergeTree", relation.dataIdentity(), intent.renamedDataDefinitionSha256());
        var originalView = new ObjectIdentity("View", relation.viewIdentity(), relation.viewDefinitionSha256());
        var stagedView = new ObjectIdentity("View", intent.replacementViewUuid(), intent.stagedViewDefinitionSha256());
        var publishedReplacement = new ObjectIdentity("View", intent.replacementViewUuid(), intent.publishedReplacementDefinitionSha256());
        var retainedView = new ObjectIdentity("View", relation.viewIdentity(), intent.retainedViewDefinitionSha256());
        String oldHash = relation.schemaRecordSha256(), newHash = intent.replacementSchemaSha256();
        var schema = observed.schemaHashes();
        boolean oldOnly = schema.equals(List.of(oldHash));
        boolean newOnly = schema.equals(List.of(newHash));
        boolean mixed = schema.size() == 2 && schema.contains(oldHash) && schema.contains(newHash);

        if (originalView.equals(observed.publishedView()) && oldOnly && !observed.pendingMutation()) {
            if (originalData.equals(observed.originalData()) && observed.renamedData() == null && observed.shadowView() == null)
                return State.ORIGINAL;
            if (observed.originalData() == null && renamedData.equals(observed.renamedData())) {
                if (observed.shadowView() == null) return State.BACKING_RENAMED;
                if (stagedView.equals(observed.shadowView())) return State.SHADOW_CREATED;
            }
        }
        if (observed.originalData() == null && renamedData.equals(observed.renamedData())
                && publishedReplacement.equals(observed.publishedView())) {
            if (retainedView.equals(observed.shadowView())) {
                if (observed.pendingMutation() && (oldOnly || newOnly || mixed)) return State.MUTATION_PENDING;
                if (oldOnly) return State.VIEW_EXCHANGED;
                if (newOnly) return State.SCHEMA_UPDATED;
            }
            if (observed.shadowView() == null && newOnly && !observed.pendingMutation()) return State.SHADOW_REMOVED;
        }
        return State.INCOMPATIBLE;
    }

    private static boolean uuid(String value) {
        return value != null && !"00000000-0000-0000-0000-000000000000".equals(value)
                && value.matches("[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}");
    }

    private static boolean hash(String value) { return value != null && value.matches("[a-f0-9]{64}"); }

    private static IllegalArgumentException invalid() { return new IllegalArgumentException(INVALID); }
}
