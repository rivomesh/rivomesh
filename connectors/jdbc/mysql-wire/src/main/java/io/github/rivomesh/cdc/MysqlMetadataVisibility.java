package io.github.rivomesh.cdc;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Locale;

/** Verifies access to the metadata needed for changes to existing MySQL-protocol tables. */
public final class MysqlMetadataVisibility {
    private MysqlMetadataVisibility() {}

    public static void requireRepairVisibility(Connection connection) throws SQLException {
        var globalGrant = java.util.regex.Pattern.compile("^GRANT (.+) ON \\*\\.\\* TO .+$",
                java.util.regex.Pattern.CASE_INSENSITIVE);
        boolean select = false, trigger = false;
        try (var statement = connection.createStatement(); var rows = statement.executeQuery("SHOW GRANTS")) {
            while (rows.next()) {
                String grant = rows.getString(1);
                if (grant.toUpperCase(Locale.ROOT).startsWith("REVOKE "))
                    throw new IllegalStateException("REPAIR_METADATA_VISIBILITY_REQUIRED");
                var match = globalGrant.matcher(grant);
                if (!match.matches()) continue;
                var privileges = List.of(match.group(1).toUpperCase(Locale.ROOT).split(",\\s*"));
                boolean all = privileges.contains("ALL PRIVILEGES");
                select |= all || privileges.contains("SELECT");
                trigger |= all || privileges.contains("TRIGGER");
            }
        }
        if (!select || !trigger) throw new IllegalStateException("REPAIR_METADATA_VISIBILITY_REQUIRED");
    }
}
