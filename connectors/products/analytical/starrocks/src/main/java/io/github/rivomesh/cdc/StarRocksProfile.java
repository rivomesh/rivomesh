package io.github.rivomesh.cdc;

import java.sql.Connection;
import java.sql.SQLException;

/** Version and OLAP engine recognition for the StarRocks JDBC profile. */
public final class StarRocksProfile {
    private StarRocksProfile() {}

    public static String version(Connection db) throws SQLException {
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

    public static boolean olapEngine(String engine) {
        return "StarRocks".equalsIgnoreCase(engine) || "OLAP".equalsIgnoreCase(engine);
    }
}
