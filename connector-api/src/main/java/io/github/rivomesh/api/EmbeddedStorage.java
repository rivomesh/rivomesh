package io.github.rivomesh.api;

import io.github.rivomesh.cdc.JournalObjectNames;
import io.github.rivomesh.cdc.TableSchema;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/** Native operations for the local durable SQL store. The host coordinates transactions and file publication. */
public interface EmbeddedStorage {
    enum FileMode { JOURNAL, JOURNAL_OFFLINE, JOURNAL_ARCHIVED, VALIDATION_CREATE, VALIDATION_EXISTING,
        VALIDATION_READ, REPAIR_PROBE, AUDIT, METRICS, CONTROL }

    enum FileKind { DATA, TRACE, LOCK }

    record JournalTable(String namespace, String table) {}

    record Catalog(Set<String> tables, Map<String, String> constraints, Map<String, String> indexes) {
        public Catalog renamed() {
            var renamedTables = new TreeSet<String>();
            for (String table : tables) {
                if (!renamedTables.add(currentName(table))) throw collision();
            }
            return new Catalog(renamedTables, renamedBindings(constraints), renamedBindings(indexes));
        }

        private static Map<String, String> renamedBindings(Map<String, String> objects) {
            var result = new TreeMap<String, String>();
            objects.forEach((name, table) -> {
                if (result.putIfAbsent(currentName(name), currentName(table)) != null) throw collision();
            });
            return result;
        }

        public static String currentName(String name) {
            String prefix = JournalObjectNames.LEGACY_PREFIX;
            if (name.startsWith(prefix)) return JournalObjectNames.CURRENT_PREFIX + name.substring(prefix.length());
            if (name.startsWith("RM3_")) return "RM_" + name.substring(prefix.length());
            return name;
        }

        public static IllegalStateException collision() {
            return new IllegalStateException("LOCAL_JOURNAL_MIGRATION_OBJECT_NAME_COLLISION");
        }
    }

    String driver();
    String fileName(String base, FileKind kind);
    String url(Path database, FileMode mode);
    String existingJournalUrl(String url);
    void configureProcess();
    boolean acceptsMemoryControl(String driver, String url);
    boolean matchesFileUrl(String url);
    boolean matchesDatabase(String productName);
    boolean automaticServer(String driver, String url);
    boolean automaticServerTransition(SQLException error);
    boolean fileInUse(SQLException error);
    boolean retryableConnection(SQLException error);
    boolean retryableWrite(Throwable failure);
    boolean missingCheckpointPayload(Throwable failure);
    String textType();
    String epochMillisQuery();
    String ordinaryTableQuery();
    void backup(Connection connection, Path archive) throws SQLException;
    void exclusive(Connection connection, boolean requireOffline) throws SQLException;
    boolean legacyLayout(Connection connection, String namespace) throws SQLException;
    JournalTable findJournal(Connection connection, String pipelineId) throws SQLException;
    Catalog catalog(Connection connection, String namespace) throws SQLException;
    void renameJournal(Connection connection, String namespace, Catalog original, String destination) throws SQLException;

    String legacyTargetId();
    String targetColumnType(TableSchema.Column column);
    Boolean targetColumnMatches(TableSchema.Column column, int jdbcType, String typeName);
    String targetClockProjection(String identifier);
    String readTargetClock(ResultSet result, int index) throws SQLException;
    void bindTargetText(PreparedStatement statement, int index, String value) throws SQLException;

    default int spiVersion() { return ConnectorProtocol.SPI.version(); }

    static EmbeddedStorage installed() { return Installed.PROVIDER; }

    static EmbeddedStorage require() {
        var provider = installed();
        if (provider == null) throw new IllegalStateException("EMBEDDED_STORAGE_PROVIDER_NOT_INSTALLED");
        return provider;
    }

    static EmbeddedStorage target(String product) {
        var provider = installed();
        return provider != null && provider.legacyTargetId().equals(product) ? provider : null;
    }

    final class Installed {
        private static final EmbeddedStorage PROVIDER = load();

        private Installed() {}

        private static EmbeddedStorage load() {
            var providers = ServiceLoader.load(EmbeddedStorage.class).iterator();
            if (!providers.hasNext()) return null;
            var provider = providers.next();
            ConnectorProtocol.SPI.requireSupported(provider.spiVersion());
            if (providers.hasNext()) throw new IllegalStateException("EMBEDDED_STORAGE_PROVIDER_AMBIGUOUS");
            return provider;
        }
    }
}
