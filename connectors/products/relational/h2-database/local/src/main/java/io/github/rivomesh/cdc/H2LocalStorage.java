package io.github.rivomesh.cdc;

import io.github.rivomesh.api.EmbeddedStorage;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Types;
import java.sql.SQLException;

/** Physical H2 settings and diagnostics for RivoMesh-managed local stores. */
public final class H2LocalStorage implements EmbeddedStorage {
    public static final String DRIVER = "org.h2.Driver";



    @Override public String driver() { return DRIVER; }

    @Override public String fileName(String base, FileKind kind) {
        return base + switch (kind) {
            case DATA -> ".mv.db";
            case TRACE -> ".trace.db";
            case LOCK -> ".lock.db";
        };
    }

    @Override public String url(Path database, FileMode mode) {
        if (mode == FileMode.JOURNAL) configureProcess();
        return "jdbc:h2:file:" + database + switch (mode) {
            case JOURNAL -> ";AUTO_SERVER=TRUE;CACHE_SIZE=4096;WRITE_DELAY=0;LOCK_TIMEOUT=10000";
            case JOURNAL_OFFLINE -> ";IFEXISTS=TRUE;AUTO_SERVER=FALSE;WRITE_DELAY=0;TRACE_LEVEL_FILE=0";
            case JOURNAL_ARCHIVED -> ";IFEXISTS=TRUE;TRACE_LEVEL_FILE=0;AUTO_SERVER=FALSE";
            case VALIDATION_CREATE, VALIDATION_EXISTING, REPAIR_PROBE ->
                ";WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE;CACHE_SIZE=8192;MAX_MEMORY_ROWS=1000"
                        + (mode == FileMode.VALIDATION_EXISTING ? ";IFEXISTS=TRUE" : "");
            case VALIDATION_READ -> ";IFEXISTS=TRUE;ACCESS_MODE_DATA=r;DB_CLOSE_ON_EXIT=FALSE;TRACE_LEVEL_FILE=0";
            case AUDIT -> ";DB_CLOSE_ON_EXIT=FALSE;WRITE_DELAY=0";
            case METRICS -> ";WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE;TRACE_LEVEL_FILE=0";
            case CONTROL -> ";WRITE_DELAY=500;DB_CLOSE_ON_EXIT=FALSE;TRACE_LEVEL_FILE=0";
        };
    }

    @Override public String existingJournalUrl(String url) { return url + ";IFEXISTS=TRUE"; }

    @Override public void configureProcess() {
        if (System.getProperty("h2.bindAddress") == null) System.setProperty("h2.bindAddress", "127.0.0.1");
    }

    @Override public boolean acceptsMemoryControl(String driver, String url) {
        return DRIVER.equals(driver) && url.startsWith("jdbc:h2:mem:");
    }

    @Override public boolean matchesFileUrl(String url) { return url.startsWith("jdbc:h2:file:"); }

    @Override public boolean matchesDatabase(String productName) { return productName.contains("h2"); }

    @Override public boolean automaticServer(String driver, String url) {
        return DRIVER.equals(driver) && url != null && url.contains(";AUTO_SERVER=TRUE");
    }

    @Override public boolean automaticServerTransition(SQLException error) {
        int code = error.getErrorCode();
        return code == 90020 || code == 8000 || code == 90067;
    }

    @Override public boolean fileInUse(SQLException error) {
        return error.getErrorCode() == 90020;
    }

    @Override public boolean retryableConnection(SQLException error) {
        return fileInUse(error) && "90020".equals(error.getSQLState());
    }

    @Override public boolean retryableWrite(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (!(cause instanceof SQLException sql) || !sql.getClass().getName().startsWith("org.h2.")) continue;
            if (automaticServerTransition(sql)
                    || sql.getErrorCode() == org.h2.api.ErrorCode.LOCK_TIMEOUT_1
                    || sql.getErrorCode() == org.h2.api.ErrorCode.CONCURRENT_UPDATE_1
                    || sql.getErrorCode() == org.h2.api.ErrorCode.DATABASE_CALLED_AT_SHUTDOWN) return true;
        }
        return false;
    }

    @Override public boolean missingCheckpointPayload(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (!(cause instanceof SQLException sql) || sql.getErrorCode() != org.h2.api.ErrorCode.GENERAL_ERROR_1
                    || !sql.getClass().getName().startsWith("org.h2.") || !"HY000".equals(sql.getSQLState())) continue;
            // AUTO_SERVER serializes the H2 exception message across JVMs without its original cause.
            if (sql.getMessage() != null && sql.getMessage().contains("java.lang.NullPointerException: Cannot read field")
                    && sql.getMessage().contains("streamStoreId")) return true;
            for (Throwable detail = sql.getCause(); detail != null; detail = detail.getCause()) {
                if (detail instanceof NullPointerException && detail.getMessage() != null
                        && detail.getMessage().contains("streamStoreId")) {
                    for (StackTraceElement frame : detail.getStackTrace()) {
                        if (frame.getClassName().equals("org.h2.mvstore.db.LobStorageMap")) return true;
                    }
                }
            }
        }
        return false;
    }

    @Override public String textType() { return "CLOB"; }

    @Override public String epochMillisQuery() {
        return "SELECT DATEDIFF('MILLISECOND',TIMESTAMP WITH TIME ZONE '1970-01-01 00:00:00+00:00',CURRENT_TIMESTAMP)";
    }

    @Override public String ordinaryTableQuery() {
        return "SELECT TABLE_TYPE='BASE TABLE' FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=?";
    }

    @Override public void backup(Connection connection, Path archive) throws SQLException {
        try (var backup = connection.prepareStatement("BACKUP TO ?")) {
            backup.setString(1, archive.toAbsolutePath().toString());
            backup.execute();
        }
    }

    @Override public void exclusive(Connection connection, boolean requireOffline) throws SQLException {
        try (var command = connection.createStatement()) {
            command.execute("SET EXCLUSIVE 1");
            if (requireOffline) try (var sessions = command.executeQuery("SELECT COUNT(*) FROM INFORMATION_SCHEMA.SESSIONS")) {
                sessions.next();
                if (sessions.getLong(1) != 2)
                    throw new IllegalStateException("LOCAL_JOURNAL_MIGRATION_STOP_WORKER_REQUIRED");
            }
        }
    }

    @Override public boolean legacyLayout(Connection connection, String namespace) throws SQLException {
        return H2JournalObjects.hasLegacyLayout(connection, namespace);
    }

    @Override public JournalTable findJournal(Connection connection, String pipelineId) throws SQLException {
        return H2JournalObjects.findJournal(connection, pipelineId);
    }

    @Override public Catalog catalog(Connection connection, String namespace) throws SQLException {
        return H2JournalObjects.catalog(connection, namespace);
    }

    @Override public void renameJournal(Connection connection, String namespace, Catalog original, String destination)
            throws SQLException {
        H2JournalObjects.rename(connection, namespace, original);
        if (!namespace.equals(destination)) try (var ddl = connection.createStatement()) {
            ddl.execute("ALTER SCHEMA " + H2JournalObjects.quote(namespace) + " RENAME TO "
                    + H2JournalObjects.quote(destination));
        }
    }

    @Override public String legacyTargetId() { return "H2"; }

    @Override public String targetColumnType(TableSchema.Column column) {
        return switch (column.type) {
            case BYTES, GEOMETRY -> "BLOB";
            case TIME -> "VARCHAR(32)";
            case JSON -> "CLOB";
            default -> null;
        };
    }

    @Override public Boolean targetColumnMatches(TableSchema.Column column, int jdbcType, String typeName) {
        return switch (column.type) {
            case TIME -> jdbcType == Types.VARCHAR;
            case JSON -> "jsonb".equals(typeName) || jdbcType == Types.CLOB;
            default -> null;
        };
    }

    @Override public String targetClockProjection(String identifier) { return identifier; }

    @Override public String readTargetClock(ResultSet result, int index) throws SQLException {
        return result.getString(index);
    }

    @Override public void bindTargetText(PreparedStatement statement, int index, String value) throws SQLException {
        statement.setString(index, value);
    }
}
