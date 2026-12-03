package io.github.rivomesh.cdc;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Locale;

/** Vendor admission for products sharing the MySQL wire protocol. */
public final class MysqlVariantProfile {
    public static final String POLARDB_VERSION_SQL = "SHOW VARIABLES LIKE '%polardb_version%'";
    public static final String POLARDB_READ_ONLY_SQL = "SELECT @@GLOBAL.read_only";
    public static final String POLARDB_PRIMARY_ENDPOINT_REQUIRED = "POLARDB_PRIMARY_ENDPOINT_REQUIRED";

    private MysqlVariantProfile() {}

    public static String verify(Connection db, TargetProduct product) throws SQLException {
        if (product == TargetProduct.STARROCKS) return starRocksVersion(db);
        String version = db.getMetaData().getDatabaseProductVersion();
        String comment = product == TargetProduct.POLARDB ? polarVersion(db) : versionComment(db);
        String identity = ((version == null ? "" : version) + " " + (comment == null ? "" : comment)).toLowerCase(Locale.ROOT);
        boolean matches = switch (product) {
            case POLARDB -> comment != null && !comment.isBlank() || identity.contains("polardb");
            case MARIADB -> identity.contains("mariadb");
            case PERCONA_SERVER -> identity.contains("percona");
            case TIDB -> identity.contains("tidb");
            case DORIS -> comment != null && comment.startsWith("doris version doris-");
            default -> throw new IllegalArgumentException("MYSQL_VARIANT_PROFILE_REQUIRED");
        };
        if (!matches) throw new IllegalStateException("CONNECTION_PROFILE_MISMATCH");
        String observed = product == TargetProduct.DORIS ? comment.substring("doris version doris-".length())
                : product == TargetProduct.POLARDB && comment != null ? comment : version;
        return observed == null ? null : observed.codePoints().filter(code -> code >= 32 && code < 127)
                .limit(96).collect(StringBuilder::new, StringBuilder::appendCodePoint, StringBuilder::append).toString();
    }

    private static String starRocksVersion(Connection db) throws SQLException {
        try (var query = db.createStatement()) {
            query.setQueryTimeout(5);
            try (var row = query.executeQuery("SELECT current_version(), @@version_comment")) {
                if (row.next()) {
                    String version = row.getString(1), comment = row.getString(2);
                    if (version != null && comment != null && (comment.startsWith("StarRocks version ")
                            || comment.equals(version) && version.matches("[0-9]+[.][0-9]+[.][0-9]+-[0-9a-f]{7,40}")))
                        return version;
                }
            } catch (SQLException rejected) {
                if ("42000".equals(rejected.getSQLState()))
                    throw new IllegalStateException("CONNECTION_PROFILE_MISMATCH");
                throw rejected;
            }
        }
        throw new IllegalStateException("CONNECTION_PROFILE_MISMATCH");
    }

    private static String polarVersion(Connection db) throws SQLException {
        return readVariable(db, POLARDB_VERSION_SQL);
    }

    private static String versionComment(Connection db) throws SQLException {
        return readVariable(db, "SHOW VARIABLES LIKE 'version_comment'");
    }

    private static String readVariable(Connection db, String sql) throws SQLException {
        try (var query = db.createStatement()) {
            query.setQueryTimeout(5);
            try (var rows = query.executeQuery(sql)) {
                return rows.next() ? rows.getString(2) : null;
            }
        }
    }

    public static void requirePolarDbPrimary(Connection db) throws SQLException {
        try (var statement = db.createStatement()) {
            statement.setQueryTimeout(5);
            try (var rows = statement.executeQuery(POLARDB_READ_ONLY_SQL)) {
                if (rows.next()) {
                    boolean readOnly = rows.getBoolean(1);
                    if (!rows.wasNull() && !readOnly) return;
                }
            }
        }
        throw new IllegalStateException(POLARDB_PRIMARY_ENDPOINT_REQUIRED);
    }

    public static void configureWriter(Connection db, TargetProduct product) throws SQLException {
        if (product == TargetProduct.POLARDB) {
            requirePolarDbPrimary(db);
            return;
        }
        if (product != TargetProduct.TIDB) return;
        try (var statement = db.createStatement()) {
            statement.setQueryTimeout(5);
            statement.execute("SET SESSION tidb_txn_mode = 'pessimistic'");
        }
    }
}
