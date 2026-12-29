package io.github.rivomesh;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;

public final class DmSnapshotProvider extends JdbcCatalogSnapshotProvider implements io.github.rivomesh.api.CaptureProvider {
    @Override public String capturePresentationKey() { return "DM_LOG_OR_OUTBOX"; }
    @Override public Map<String,Factory> captureFactories() {
        return Map.of("TRANSACTIONAL_OUTBOX", c -> selected(c,false), "DM_LOGMNR_V1", c -> selected(c,true));
    }

    private io.github.rivomesh.cdc.SourceAdapter selected(io.github.rivomesh.api.CaptureProvider.Context c,
                                                         boolean nativeLog) throws Exception {
        var input=c.settings();
        var login=input.login();
        var source=new NativeSettings(input.clusterId(),login.endpoint(),login.username(),login.credential(),
                input.expectedVersion(),true,!nativeLog,input.namespaces(),input.sourceTables());
        var settings=new Settings(source,c.database());
        validate(settings,c.maxRows());
        var catalog=open(settings,new io.github.rivomesh.api.DatabaseSourceProvider.Context(
                c.journalNamespace(),null,c.maxRows(),input.namespaces(),input.sourceTables(),login.jdbc()));
        if (!nativeLog) return catalog;
        try { return new DmArchiveSource(catalog,c); }
        catch(Exception e){ catalog.close(); throw e; }
    }

    @Override public String product() { return "DM"; }
    @Override protected String driver() { return "dm.jdbc.driver.DmDriver"; }
    @Override protected String endpointPrefix() { return "jdbc:dm://"; }

    @Override protected String tablesSql() {
        return """
                SELECT t.TABLE_NAME,o.OBJECT_ID,CASE WHEN t.TEMPORARY='N' AND t.PARTITIONED='NO' THEN 1 ELSE 0 END
                FROM ALL_TABLES t JOIN ALL_OBJECTS o ON o.OWNER=t.OWNER AND o.OBJECT_NAME=t.TABLE_NAME
                WHERE t.OWNER=? AND o.OBJECT_TYPE='TABLE' ORDER BY t.TABLE_NAME
                """;
    }

    @Override protected void check(Connection connection, String database) throws SQLException {
        DmConnectionProfile.check(connection);
    }

    @Override protected Map<String, String> positionFields(Connection connection, Settings settings) throws SQLException {
        try (var query = connection.createStatement()) {
            query.setQueryTimeout(5);
            try (var row = query.executeQuery("SELECT SYS_CONTEXT('USERENV','DB_NAME'), DB_MAGIC FROM V$RLOG")) {
                if (!row.next()) throw new IllegalStateException("DM_SOURCE_IDENTITY_UNAVAILABLE");
                String name = row.getString(1);
                long magic = row.getLong(2);
                if (name == null || row.wasNull() || magic == 0 || row.next())
                    throw new IllegalStateException("DM_SOURCE_IDENTITY_UNAVAILABLE");
                return Map.of("database", name, "system", Long.toString(magic), "mode", "snapshot");
            }
        }
    }
}
