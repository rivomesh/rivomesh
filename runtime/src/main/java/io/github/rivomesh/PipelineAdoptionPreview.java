package io.github.rivomesh;

import io.github.rivomesh.api.DatabaseSourceProvider.LegacyTaskFeature;
import io.github.rivomesh.cdc.JdbcTargets;

import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.JdbcSink;
import io.github.rivomesh.cdc.IndexPolicy;
import io.github.rivomesh.cdc.TargetAdoptionRead;
import io.github.rivomesh.cdc.RowValues;
import io.github.rivomesh.cdc.SourceAdapter;
import io.github.rivomesh.cdc.TableSchema;

import java.nio.charset.StandardCharsets;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.HexFormat;
import java.util.TreeMap;

/** Read-only preflight for assessing an existing, unowned SQL destination. */
final class PipelineAdoptionPreview {
    private static final int MAXIMUM_TABLES = 100;
    private static final int MAXIMUM_ROWS = 100_000;
    private static final int MAXIMUM_ROW_BYTES = 4 * 1024 * 1024;
    private static final long MAXIMUM_RETAINED_BYTES = 64L * 1024 * 1024;
    private static final long SOURCE_GATE_MILLIS = 15_000;
    private static final long READ_MILLIS = 120_000;

    private PipelineAdoptionPreview() {}

    static Map<String,Object> inspect(PipelineConfig config, String targetId) throws Exception {
        if (!config.supportsLegacyTask(LegacyTaskFeature.ADOPT_EXISTING_TARGET)) throw rejected("ADOPTION_SOURCE_PRODUCT_UNSUPPORTED");
        PipelineConfig.Target target = config.targets.stream().filter(item -> item.id.equals(targetId))
                .findFirst().orElseThrow(() -> rejected("ADOPTION_TARGET_UNKNOWN"));
        if (!JdbcTargets.supportsRecovery(target.productId(), io.github.rivomesh.api.JdbcTargetProvider.RecoveryCapability.TARGET_ADOPTION)) throw rejected("ADOPTION_TARGET_PRODUCT_UNSUPPORTED");

        try (SourceAdapter source = PipelineSources.open(config, "adoption-preview")) {
            List<TableSchema> discovered = source.discover();
            if (discovered.size() > MAXIMUM_TABLES) throw rejected("ADOPTION_TABLE_LIMIT");
            List<TableSchema> selected = discovered.stream()
                    .filter(table -> target.mappings.containsKey(table.database)).toList();
            if (selected.isEmpty()) throw rejected("ADOPTION_TARGET_NO_MAPPED_TABLES");
            try (TargetAdoptionRead destination = JdbcSink.adoptionRead(config.targetSettings(target, "adoption-preview"), READ_MILLIS);
                 SourceAdapter.ConsistentRead view = source.consistentRead(discovered, SOURCE_GATE_MILLIS, READ_MILLIS)) {
                boolean owned = destination.pin(selected);
                Instant observed = Instant.now();
                view.releaseWrites();
                Map<String,Object> result = new LinkedHashMap<>();
                result.put("targetId", targetId);
                result.put("observedAt", observed.toString());
                result.put("sourceBoundarySha256", Codec.sha256(Codec.encode(view.baseline())));
                result.put("mode", "ADOPTION_PREVIEW");
                List<Map<String,Object>> tables = new ArrayList<>();
                boolean blocked = false;
                boolean different = false;
                for (TableSchema table : selected) {
                    view.verify();
                    Map<String,Object> values = new LinkedHashMap<>();
                    values.put("sourceSchema", table.database);
                    values.put("targetSchema", target.mappings.get(table.database));
                    values.put("table", table.name);
                    List<IndexPolicy.Decision> indexPlan = IndexPolicy.plan(table, target.product, target.uniquePolicy);
                    if (!indexPlan.isEmpty()) values.put("indexPlan", indexPlan);
                    String blocker = owned ? "ADOPTION_TARGET_CHECKPOINT_EXISTS" : destination.blocker(table);
                    if (blocker != null) {
                        blocked = true;
                        values.put("blocker", blocker);
                    } else {
                        RowComparison comparison = compare(view, destination, table);
                        different |= comparison.missing() != 0 || comparison.extra != 0 || comparison.changed != 0;
                        values.put("sourceRows", comparison.sourceRows);
                        values.put("targetRows", comparison.targetRows);
                        values.put("missing", comparison.missing());
                        values.put("extra", comparison.extra);
                        values.put("changed", comparison.changed);
                        values.put("matched", comparison.targetRows - comparison.changed - comparison.extra);
                    }
                    tables.add(values);
                }
                view.verify();
                destination.verify();
                result.put("status", blocked ? "BLOCKED" : different ? "DIFFERENCES_FOUND" : "MATCH_REQUIRES_VERIFIED_BASELINE");
                result.put("tables", tables);
                return result;
            }
        } catch (SyncFailure failure) {
            throw rejected(code(failure.code));
        } catch (SQLException failure) {
            throw rejected(code("SQL_" + failure.getSQLState()));
        } catch (IllegalArgumentException | IllegalStateException failure) {
            throw rejected(code(failure.getMessage()));
        }
    }

    private static RowComparison compare(SourceAdapter.ConsistentRead view, TargetAdoptionRead destination,
                                         TableSchema table) throws Exception {
        RowComparison comparison = new RowComparison(table);
        try (SourceAdapter.Snapshot rows = view.table(table)) {
            for (List<List<Cell>> batch; !(batch = rows.next(1)).isEmpty();) comparison.source(batch.get(0));
        }
        destination.scan(table, MAXIMUM_ROW_BYTES, comparison::target);
        return comparison;
    }

    static final class RowComparison {
        private final TableSchema table;
        private final Map<String,String> expected = new HashMap<>();
        private final int maximumRows;
        private final int maximumRowBytes;
        private final long maximumRetainedBytes;
        private long retainedBytes;
        private int sourceRows;
        private int targetRows;
        private int extra;
        private int changed;

        RowComparison(TableSchema table) {
            this(table, MAXIMUM_ROWS, MAXIMUM_ROW_BYTES, MAXIMUM_RETAINED_BYTES);
        }

        RowComparison(TableSchema table, int maximumRows, int maximumRowBytes, long maximumRetainedBytes) {
            this.table = table;
            this.maximumRows = maximumRows;
            this.maximumRowBytes = maximumRowBytes;
            this.maximumRetainedBytes = maximumRetainedBytes;
        }

        void source(List<Cell> row) {
            if (++sourceRows > maximumRows) throw rejected("ADOPTION_SOURCE_ROW_LIMIT");
            String canonical = canonical(row);
            String key = RowValues.identity(table, row, null);
            // UTF-16 worst case plus fixed map/row overhead.
            retainedBytes += 2L * (canonical.length() + key.length()) + 128;
            if (retainedBytes > maximumRetainedBytes) throw rejected("ADOPTION_COMPARISON_MEMORY_LIMIT");
            if (expected.putIfAbsent(key, canonical) != null) throw rejected("ADOPTION_SOURCE_IDENTITY_DUPLICATE");
        }

        void target(List<Cell> row) {
            if (++targetRows > maximumRows) throw rejected("ADOPTION_TARGET_ROW_LIMIT");
            String canonical = canonical(row);
            String source = expected.remove(RowValues.identity(table, row, null));
            if (source == null) extra++;
            else if (!source.equals(canonical)) changed++;
        }

        int missing() {
            return expected.size();
        }

        int sourceRows() {
            return sourceRows;
        }

        boolean matched() {
            return missing() == 0 && extra == 0 && changed == 0;
        }

        /** Called after loading the source and before its matched keys are removed by the target scan. */
        String sourceDigest() throws Exception {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            for (Map.Entry<String,String> row : new TreeMap<>(expected).entrySet()) {
                hash(digest, row.getKey());
                hash(digest, row.getValue());
            }
            return HexFormat.of().formatHex(digest.digest());
        }

        private static void hash(MessageDigest digest, String value) {
            byte[] encoded = value.getBytes(StandardCharsets.UTF_8);
            digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(encoded.length).array());
            digest.update(encoded);
        }

        private String canonical(List<Cell> row) {
            long bytes = 64L * row.size();
            for (Cell cell : row) if (cell.value != null) bytes += cell.value.getBytes(StandardCharsets.UTF_8).length;
            if (bytes > maximumRowBytes) throw rejected("ADOPTION_ROW_TOO_LARGE");
            String canonical = RowValues.canonical(table, row);
            if (canonical.getBytes(StandardCharsets.UTF_8).length > maximumRowBytes) {
                throw rejected("ADOPTION_ROW_TOO_LARGE");
            }
            return canonical;
        }
    }

    private static IllegalStateException rejected(String code) {
        return new IllegalStateException(code);
    }

    private static String code(String value) {
        return value != null && value.matches("[A-Z][A-Z0-9_]{2,95}") ? value : "ADOPTION_PREVIEW_FAILED";
    }
}
