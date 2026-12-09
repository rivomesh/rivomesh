package io.github.rivomesh.sqlserver;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.DatabaseSourceProvider;
import io.github.rivomesh.api.NativeSnapshotProvider;
import io.github.rivomesh.cdc.SourceAdapter;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static io.github.rivomesh.sqlserver.SqlServerCdcSource.require;

public final class SqlServerSourceProvider implements DatabaseSourceProvider.Configured<SqlServerSourceProvider.Settings> {
    public record Settings(NativeSettings source, String database, String url, List<String> tables,
                           String fenceTable, long snapshotTimeoutMillis, String startLsn, String startDatabaseGuid) {
        @Override public String toString() { return "SQL Server capture settings"; }
    }

    @Override public String product() { return "SQLSERVER"; }
    @Override public String initialConnectionReviewCode() { return "SOURCE_CONNECTION_CHECK_PASSED"; }
    @Override public Class<Settings> settingsType() { return Settings.class; }

    @Override public Settings settings(NativeSettings source, String database, JsonNode options) {
        var tables = new ArrayList<String>();
        if (options.path("tables").isArray()) options.path("tables").forEach(table -> tables.add(table.textValue()));
        return new Settings(source, database, options.path("url").textValue(), tables,
                options.path("fenceTable").textValue(), options.path("snapshotTimeoutMillis").asLong(),
                options.path("startLsn").textValue(), options.path("startDatabaseGuid").textValue());
    }

    @Override public String validate(Settings options, int maximumRows) {
        NativeSettings source = options.source();
        require(options.url() != null && options.url().startsWith("jdbc:sqlserver://")
                && source.username() != null && !source.username().isBlank() && SqlServerCdcSource.identifier(options.database())
                && source.clusterId() != null && source.clusterId().matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}"), "SQLSERVER_SOURCE_CONFIGURATION_INVALID");
        require("SINGLE".equals(source.topology()) && source.noPeerNodes(), "SQLSERVER_SINGLE_SOURCE_REQUIRED");
        require(source.healthCheckMillis() >= 100 && maximumRows > 0 && maximumRows <= 1_000_000
                && options.snapshotTimeoutMillis() >= 1000 && options.snapshotTimeoutMillis() <= 300000,
                "SQLSERVER_SOURCE_LIMIT_INVALID");
        require(SqlServerCdcSource.tableName(options.fenceTable()) && !options.tables().isEmpty()
                && options.tables().size() <= 200 && options.tables().stream().allMatch(SqlServerCdcSource::tableName),
                "SQLSERVER_SOURCE_TABLE_LIST_INVALID");
        Set<String> names = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        names.add(options.fenceTable());
        for (String name : options.tables())
            require(names.add(name), "SQLSERVER_SOURCE_DUPLICATE_TABLE");
        Set<String> mapped = new TreeSet<>();
        for (String name : options.tables()) mapped.add(name.substring(0, name.indexOf('.')));
        require(mapped.equals(new TreeSet<>(source.databases())), "SQLSERVER_SOURCE_SCHEMA_MAPPING_INVALID");
        require(source.expectedVersion() == null || source.expectedVersion().matches("(?:14|15|16|17)(?:[.][0-9]+){0,3}"),
                "SQLSERVER_EXPECTED_VERSION_INVALID");
        if (options.startLsn() == null && options.startDatabaseGuid() == null) return null;
        require(options.startLsn() != null && options.startDatabaseGuid() != null
                && options.startDatabaseGuid().matches("(?i)[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}"),
                "SQLSERVER_HISTORICAL_START_IDENTITY_REQUIRED");
        return SqlServerCdcSource.validLsn(options.startLsn().replaceFirst("(?i)^0x", "").toLowerCase(Locale.ROOT));
    }

    @Override public Map<String, String> normalizedOptions(Settings settings) {
        return settings.startDatabaseGuid() == null ? Map.of()
                : Map.of("startDatabaseGuid", settings.startDatabaseGuid().toLowerCase(Locale.ROOT));
    }

    static Connection connect(Settings settings, NativeSnapshotProvider.JdbcAccess jdbc) throws SQLException {
        NativeSettings source = settings.source();
        return jdbc.open(SqlServerTargetDialect.DRIVER, settings.url(), source.username(), source.credential(), Map.of());
    }

    @Override public Connection openInspection(Settings settings, NativeSnapshotProvider.JdbcAccess jdbc) throws SQLException {
        return connect(settings, jdbc);
    }

    @Override public SourceAdapter open(Settings settings, Context context) {
        return new SqlServerCdcSource(settings, context);
    }
}
