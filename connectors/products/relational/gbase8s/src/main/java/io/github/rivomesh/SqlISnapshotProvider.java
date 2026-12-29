package io.github.rivomesh;

import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.TableSchema;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

public final class SqlISnapshotProvider extends JdbcCatalogSnapshotProvider implements io.github.rivomesh.api.CaptureProvider {
    @Override public String capturePresentationKey() { return "SQLI_CDC_OR_OUTBOX"; }
    @Override public Map<String,Factory> captureFactories() {
        return Map.of("TRANSACTIONAL_OUTBOX", c -> selected(c,false), "GBASE8S_CDC_V66", c -> selected(c,true));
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
        try { return new GbaseLiveSource(catalog,c); }
        catch(Exception e){ catalog.close(); throw e; }
    }

    private static final SqlIConnectionProfile PROFILE = new SqlIConnectionProfile();

    @Override public String product() { return "GBASE_8S"; }
    @Override protected String diagnosticProduct() { return "GBASE8S"; }
    @Override protected String driver() { return "com.gbasedbt.jdbc.Driver"; }
    @Override protected String endpointPrefix() { return "jdbc:gbasedbt-sqli://"; }

    @Override protected String tablesSql() {
        return """
                SELECT TRIM(tabname),tabid,CASE WHEN tabtype='T' THEN 1 ELSE 0 END
                FROM systables WHERE owner=? AND tabid>=1000 AND tabtype='T' ORDER BY tabname
                """;
    }

    @Override protected Map<String, String> driverProperties() { return Map.of("DELIMIDENT", "Y", "IFX_SOC_TIMEOUT", "30000"); }

    @Override protected void check(Connection connection, String database) throws SQLException {
        PROFILE.checkWriter(connection, database);
    }

    @Override protected boolean matchesDatabase(Connection connection) throws SQLException { return SqlIConnectionProfile.matches(connection); }

    // SQLI resolves these names in the connected owner scope. Reject ambiguous or foreign objects.
    @Override protected boolean qualifyChangeTables() { return false; }

    @Override protected void verifyChangeKey(Connection db, TableSchema table) throws SQLException {
        try (var query = db.prepareStatement("SELECT owner,tabname,tabtype FROM systables WHERE tabname IN (?,?)")) {
            var expected = new HashSet<>(Set.of("rm_cdc_head", "rm_cdc_" + table.name));
            query.setString(1,"rm_cdc_head");
            query.setString(2,"rm_cdc_" + table.name);
            query.setQueryTimeout(10);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    if (!table.database.equals(rows.getString(1).trim()) || !"T".equals(rows.getString(3))
                            || !expected.remove(rows.getString(2).trim())) throw new SQLException("OUTBOX_SCHEMA_INVALID");
                }
            }
            if (!expected.isEmpty()) throw new SQLException("OUTBOX_SCHEMA_INVALID");
        }
    }

    @Override protected void resolvePrimaryKey(Connection db, TableSchema table) throws SQLException {
        var keys = Gbase8sCatalog.primaryColumns(db, table.database, table.name);
        if (!table.primaryKey.isEmpty() && !table.primaryKey.equals(keys))
            throw new SQLException("OUTBOX_SCHEMA_INVALID");
        table.primaryKey = keys;
        JdbcSnapshotRows.requireNonNullPrimaryKey(table);
        table.validate();
    }

    @Override protected void checkScope(Connection connection, String schema) throws SQLException {
        if (!schema.equalsIgnoreCase(connection.getMetaData().getUserName()))
            throw new IllegalStateException("GBASE8S_SOURCE_OWNER_LOGIN_REQUIRED");
    }

    @Override protected Map<String, String> positionFields(Connection connection, Settings settings) throws SQLException {
        try (var query = connection.createStatement(); var row = query.executeQuery("""
                SELECT TRIM(name), owner, created, partnum FROM sysmaster.sysdatabases
                WHERE name=DBINFO('dbname')
                """)) {
            if (!row.next()) throw new IllegalStateException("GBASE8S_SOURCE_IDENTITY_UNAVAILABLE");
            return Map.of("database", row.getString(1), "system",
                    Codec.sha256(settings.source().endpoint() + "/" + row.getString(2) + "/" + row.getString(3)
                            + "/" + row.getString(4)), "mode", "snapshot");
        }
    }

    @Override public Set<String> publicDiagnosticCodes() {
        var codes = new HashSet<>(super.publicDiagnosticCodes());
        codes.add("GBASE8S_SOURCE_OWNER_LOGIN_REQUIRED");
        return Set.copyOf(codes);
    }
}
