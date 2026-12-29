package io.github.rivomesh;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.DatabaseSourceProvider;
import io.github.rivomesh.api.CaptureProvider;
import io.github.rivomesh.api.NativeSnapshotProvider.JdbcAccess;
import io.github.rivomesh.cdc.SourceAdapter;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;
import java.util.Set;

/** Shared repeatable-read snapshots for PostgreSQL-compatible databases with the V1 lineage tuple. */
public abstract class PgCompatibleSnapshotProvider implements DatabaseSourceProvider.Configured<PgCompatibleSnapshotProvider.Settings>, CaptureProvider {
    @Override public final boolean transactionalOutbox() { return true; }

    @FunctionalInterface
    protected interface Admission { void check(Connection connection) throws SQLException; }

    private final String product;
    private final String driver;
    private final String prefix;
    private final String relationPredicate;
    private final String generatedColumn;
    private final Admission admission;

    protected PgCompatibleSnapshotProvider(String product, String driver, String prefix, String relationPredicate,
                                           String generatedColumn, Admission admission) {
        this.product = product;
        this.driver = driver;
        this.prefix = prefix;
        this.relationPredicate = relationPredicate;
        this.generatedColumn = generatedColumn;
        this.admission = admission;
    }

    final String driver() { return driver; }
    final String relationPredicate() { return relationPredicate; }
    final String generatedColumn() { return generatedColumn; }
    final void check(Connection connection) throws SQLException { admission.check(connection); }

    public record Settings(NativeSettings source, String database) implements CaptureProvider.DatabaseSelection {}

    protected abstract PgSlotProtocol protocol();

    @Override public Map<String,Factory> captureFactories() {
        return Map.of("TRANSACTIONAL_OUTBOX", ctx -> selected(ctx,false),
                protocol().route(), ctx -> selected(ctx,true));
    }

    private SourceAdapter selected(CaptureProvider.Context context, boolean logical) throws Exception {
        var input=context.settings();
        var login=input.login();
        var source=new NativeSettings(input.clusterId(),login.endpoint(),login.username(),login.credential(),
                input.expectedVersion(),true,true,input.namespaces(),input.sourceTables());
        var selection=new Settings(source,context.database());
        validate(selection,context.maxRows());
        var base=new PgCompatibleSnapshotSource(this,selection,login.jdbc());
        if (!logical) return JdbcOutboxSource.bind(source,context.maxRows(),base,base::begin,null);
        return new PgSlotSource(base,protocol(),input.clusterId(),context.maxRows());
    }

    @Override public String product() { return product; }
    @Override public Class<Settings> settingsType() { return Settings.class; }

    @Override public Settings settings(NativeSettings source, String database, JsonNode options) {
        return new Settings(source, database);
    }

    @Override public String validate(Settings settings, int maximumRows) {
        var source = settings.source();
        if (source.endpoint() == null || settings.database() == null || settings.database().isBlank()
                || source.username() == null || source.username().isBlank()
                || source.clusterId() == null || !source.clusterId().matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
                || !source.singlePrimary())
            throw new IllegalArgumentException(product + "_SOURCE_CONFIGURATION_INVALID");
        if (!source.endpoint().startsWith(prefix)) throw new IllegalArgumentException("TARGET_URL_INVALID");
        JdbcOutboxSource.validate(source);
        return null;
    }

    @Override public SourceAdapter open(Settings settings, DatabaseSourceProvider.Context context) throws Exception {
        var catalog = new PgCompatibleSnapshotSource(this, settings, context.jdbc());
        return JdbcOutboxSource.bind(settings.source(), context.maximumRows(), catalog, catalog::begin, null);
    }

    @Override public Connection openInspection(Settings settings, JdbcAccess jdbc) throws SQLException {
        var source = settings.source();
        return open(jdbc, source.endpoint(), source.username(), source.credential());
    }

    @Override public boolean metadataMayOmitCatalog() { return true; }

    @Override public Set<String> publicDiagnosticCodes() {
        return Set.of(product + "_SOURCE_CONFIGURATION_INVALID", product + "_SOURCE_SNAPSHOT_ONLY",
                product + "_SOURCE_DATABASE_CHANGED", product + "_SOURCE_IDENTITY_CHANGED",
                product + "_SOURCE_POSITION_CHANGED", product + "_SOURCE_TABLE_PROFILE_UNSUPPORTED",
                product + "_SOURCE_TABLE_SCOPE_UNAVAILABLE", product + "_SOURCE_GENERATED_COLUMN_REQUIRES_PLAN");
    }

    final Connection open(JdbcAccess jdbc, String url, String username, String password) throws SQLException {
        return jdbc.open(driver, url, username, password, Map.of());
    }
}
