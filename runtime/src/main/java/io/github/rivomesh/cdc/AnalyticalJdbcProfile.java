package io.github.rivomesh.cdc;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Locale;

/** Verify the vendor behind a shared wire protocol before opening a workspace or a snapshot. */
public final class AnalyticalJdbcProfile {
    private AnalyticalJdbcProfile() {}

    public static boolean supports(TargetProduct product) {
        return product == TargetProduct.SAP_HANA || product == TargetProduct.STARROCKS || product.mppPostgres();
    }

    public static String requireWritableCoordinator(Connection connection, TargetProduct product) throws SQLException {
        if (!product.mppPostgres()) throw new IllegalArgumentException("MPP_COORDINATOR_REQUIRED");
        String version = verify(connection, product);
        if (!(product == TargetProduct.GREENPLUM ? "6.25.3" : "2.2.0").equals(version))
            throw new IllegalStateException("MPP_WRITER_VERSION_UNSUPPORTED");
        try (var query = connection.createStatement()) {
            query.setQueryTimeout(5);
            try (var row = query.executeQuery("""
                    SELECT current_setting('gp_role'), current_setting('server_encoding'),
                           current_setting('transaction_read_only')
                    """)) {
                if (!row.next() || !"dispatch".equals(row.getString(1)) || !"UTF8".equals(row.getString(2))
                        || !"off".equals(row.getString(3)))
                    throw new IllegalStateException("MPP_WRITABLE_UTF8_COORDINATOR_REQUIRED");
            }
        }
        return version;
    }

    public static void configureWriter(Connection connection, TargetProduct product) throws SQLException {
        requireWritableCoordinator(connection, product);
        try (var query = connection.createStatement()) {
            query.setQueryTimeout(5);
            query.execute("SET synchronous_commit=on");
            query.execute("SET gp_create_table_random_default_distribution=off");
            if (product == TargetProduct.GREENPLUM)
                query.execute("SET gp_default_storage_options='appendonly=false'");
            else query.execute("SET default_table_access_method='heap'");
            query.execute("SET lock_timeout='5s'");
        }
    }

    public static String verify(Connection connection, TargetProduct product) throws SQLException {
        if (product == TargetProduct.STARROCKS) return MysqlVariantProfile.verify(connection, product);
        if (product == TargetProduct.SAP_HANA) {
            var metadata = connection.getMetaData();
            String engine = metadata.getDatabaseProductName();
            if (engine == null || !("HDB".equalsIgnoreCase(engine) || engine.toLowerCase(Locale.ROOT).contains("hana")))
                throw new IllegalStateException("CONNECTION_PROFILE_MISMATCH");
            return metadata.getDatabaseProductVersion();
        }
        if (!product.mppPostgres()) throw new IllegalArgumentException("PRODUCT_NOT_ENABLED");
        try (var statement = connection.createStatement()) {
            statement.setQueryTimeout(5);
            try (var rows = statement.executeQuery("SELECT pg_catalog.version()")) {
                if (!rows.next()) throw new IllegalStateException("CONNECTION_PROFILE_MISMATCH");
                String version = rows.getString(1);
                String signature = version.toLowerCase(Locale.ROOT);
                boolean cloudberry = signature.contains("cloudberry");
                if (product == TargetProduct.CLOUDBERRY ? !cloudberry : cloudberry || !signature.contains("greenplum"))
                    throw new IllegalStateException("CONNECTION_PROFILE_MISMATCH");
                var release = java.util.regex.Pattern.compile("(?i)(?:greenplum|cloudberry)(?: database)?[ /]+([0-9]+(?:\\.[0-9]+)+)").matcher(version);
                return release.find() ? release.group(1) : null;
            }
        }
    }
}
