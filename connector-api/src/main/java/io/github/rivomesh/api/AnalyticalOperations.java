package io.github.rivomesh.api;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.cdc.AnalyticalReceiptTable;
import io.github.rivomesh.cdc.Journal;
import io.github.rivomesh.cdc.PublicationStore;
import io.github.rivomesh.cdc.TableSchema;

import java.sql.SQLException;
import java.util.List;
import java.util.Map;

/** Operations required to keep established analytical V1 task and maintenance workflows. */
public interface AnalyticalOperations extends AnalyticalReceiptVerifier {
    enum BaselineDelivery { COPY_SNAPSHOT, RETAIN_EXISTING }

    record Baseline(boolean configured, boolean publicationOnly, BaselineDelivery delivery, String errorPrefix) {
        public IllegalStateException invalid(String reason) {
            return new IllegalStateException(errorPrefix + reason);
        }
    }

    /** Product-owned translation of the persisted V1 configuration into runtime and identity fields. */
    record V1Configuration(JsonNode document, Map<String, String> options, int maximumMessageBytes,
                           Map<String, Object> identity) {}

    default V1Configuration legacyConfiguration(JsonNode document) {
        throw new UnsupportedOperationException("ANALYTICAL_V1_OPTIONS_UNSUPPORTED");
    }

    default String legacyIndexPlansKey() { return null; }
    default String legacyProbeLabel() { return null; }

    default Object legacyProbeResult(Settings settings) throws Exception { return probe(settings); }

    default Map<String, Object> legacyTablePreview(TableSchema table, Settings settings) {
        var plan = indexPlan(table, settings);
        return plan == null ? Map.of() : Map.of("plan", plan);
    }

    default String businessIdentifier(String name) { return name; }

    default boolean supportsPrecedingCommit() { return true; }

    default boolean supportsReceiptMigration() { return true; }

    default long legacyReceiptRenameMillis(Settings settings) { return 0; }

    default boolean legacyPublicationStart(Map<String, String> options) { return false; }

    default void validateLegacyRoute(String namespace, String table) {}

    default void validateMappings(String receiptNamespace, Map<String, String> mappings) {}

    default void validateResolvedRoutes(List<TableSchema> tables, AnalyticalRouting routing) {}

    void validateV1Options(TaskScope.Target scope, Login login, Map<String, String> options, int maximumMessageBytes);
    void validateBaseline(TaskScope.Target scope, Map<String, String> options);

    record BaselineStart(boolean localJournal, boolean historicalStart) {}

    default void validateBaseline(TaskScope.Target scope, Map<String, String> options, BaselineStart start) {
        validateBaseline(scope, options);
    }
    boolean allowsIncrementalOnly(TaskScope.Target scope, Map<String, String> options);
    Baseline baseline(Map<String, String> options, boolean incrementalOnly);

    void validateTransport(Login login, Map<String, String> options);
    void validateNamespace(String namespace);
    default void validateTableName(String name) {}
    AnalyticalReceiptTable openReceiptTable(Settings settings, boolean legacy) throws Exception;

    void retainBaseline(Settings settings, Journal journal, PublicationStore store, long epoch,
                        AnalyticalBaseline.PriorReceipt receipt, TableSchema table, Journal.SnapshotState snapshot,
                        AnalyticalBaseline.Health health) throws Exception;

    List<String> tables(Login login, Map<String, String> options, String namespace, String after, int limit) throws Exception;
    Map<String, Object> describe(Login login, Map<String, String> options, String namespace, String table) throws Exception;

    default JsonNode runStatement(Login login, Map<String, String> options, String sql,
                                  String database) throws Exception {
        throw new UnsupportedOperationException("ANALYTICAL_WORKSPACE_UNSUPPORTED");
    }

    default JsonNode workspaceDatabases(Login login, Map<String, String> options, int limit) throws Exception {
        throw new UnsupportedOperationException("ANALYTICAL_WORKSPACE_UNSUPPORTED");
    }

    default SQLException workspaceFailure(Exception failure) {
        return new SQLException("ANALYTICAL_WORKSPACE_FAILED", "08006", failure);
    }
}
