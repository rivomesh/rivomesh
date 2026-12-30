package io.github.rivomesh.cdc;

import com.fasterxml.jackson.core.type.TypeReference;
import io.github.rivomesh.MysqlCatalogSnapshot;

import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Locale;
import java.util.Map;

/** Runs the version and writable-session checks declared by MySQL-wire products. */
public final class MysqlVariantProfile {
    public record Rules(String marker, String versionSql, boolean acceptNonEmptyVersionVariable,
                        boolean showVersionVariable, String primarySql, String primaryFailure, String writerSql,
                        boolean canVerifyWithoutServerUuid, boolean reportIdentity, String sourceIdentitySql,
                        boolean readOnlySnapshotTransaction, String captureVersion, String captureAddressError,
                        boolean fixedRoleProbe, boolean journalReadiness, boolean journalDriverName) {}

    private static final Map<String, Rules> PROFILES = read();

    private MysqlVariantProfile() {}

    public static Rules rules(String product) {
        return product == null ? null : PROFILES.get(product);
    }

    public static boolean known(String product) { return rules(product) != null; }

    public static java.util.Set<String> publicPrimaryFailures() {
        return PROFILES.values().stream().map(Rules::primaryFailure).filter(java.util.Objects::nonNull)
                .collect(java.util.stream.Collectors.toUnmodifiableSet());
    }

    public static boolean journalDriverName(String name) {
        return name.contains("mysql") || PROFILES.values().stream()
                .anyMatch(profile -> profile.journalDriverName() && name.contains(profile.marker()));
    }

    public static boolean supportsChangeCapture(String product) {
        var rules = rules(product);
        return rules != null && rules.captureVersion() != null;
    }

    public static MysqlCatalogSnapshot.Profile snapshot(String product) {
        var rules = require(product);
        return new MysqlCatalogSnapshot.Profile(connection -> {
            verify(connection, rules);
            return MysqlCatalogSnapshot.observeIdentity(connection, rules.sourceIdentitySql());
        }, rules.readOnlySnapshotTransaction(), java.util.Set.of("InnoDB"));
    }

    static String verifyWritable(Connection db, String product) throws SQLException {
        String version = verify(db, product);
        requireWritableEndpoint(db, product);
        return version;
    }

    public static String verify(Connection db, String product) throws SQLException {
        return verify(db, require(product));
    }

    private static String verify(Connection db, Rules rules) throws SQLException {
        String version = db.getMetaData().getDatabaseProductVersion();
        String comment;
        try (var query = db.createStatement()) {
            query.setQueryTimeout(5);
            try (var rows = query.executeQuery(rules.versionSql())) {
                comment = rows.next() ? rows.getString(2) : null;
            }
        }
        String identity = ((version == null ? "" : version) + " " + (comment == null ? "" : comment)).toLowerCase(Locale.ROOT);
        if (!(rules.acceptNonEmptyVersionVariable() && comment != null && !comment.isBlank())
                && !identity.contains(rules.marker())) throw new IllegalStateException("CONNECTION_PROFILE_MISMATCH");
        String observed = rules.showVersionVariable() && comment != null ? comment : version;
        return observed == null ? null : observed.codePoints().filter(code -> code >= 32 && code < 127)
                .limit(96).collect(StringBuilder::new, StringBuilder::appendCodePoint, StringBuilder::append).toString();
    }

    public static boolean verifyWithoutServerUuid(Connection db) throws SQLException {
        String version = db.getMetaData().getDatabaseProductVersion().toLowerCase(Locale.ROOT);
        for (var rules : PROFILES.values()) {
            if (rules.canVerifyWithoutServerUuid() && version.contains(rules.marker())) {
                verify(db, rules);
                return true;
            }
        }
        return false;
    }

    public static void requireWritableEndpoint(Connection db, String product) throws SQLException {
        var rules = require(product);
        if (rules.primarySql() == null) return;
        try (var statement = db.createStatement()) {
            statement.setQueryTimeout(5);
            try (var rows = statement.executeQuery(rules.primarySql())) {
                if (rows.next()) {
                    boolean readOnly = rows.getBoolean(1);
                    if (!rows.wasNull() && !readOnly) return;
                }
            }
        }
        throw new IllegalStateException(rules.primaryFailure());
    }

    public static void configureWriter(Connection db, String product) throws SQLException {
        requireWritableEndpoint(db, product);
        String writerSql = require(product).writerSql();
        if (writerSql == null) return;
        try (var statement = db.createStatement()) {
            statement.setQueryTimeout(5);
            statement.execute(writerSql);
        }
    }

    private static Rules require(String product) {
        var rules = rules(product);
        if (rules == null) throw new IllegalArgumentException("MYSQL_VARIANT_PROFILE_REQUIRED");
        return rules;
    }

    private static Map<String, Rules> read() {
        try (var resource = MysqlVariantProfile.class.getResourceAsStream("/META-INF/rivomesh/mysql-compatible-v1.json")) {
            if (resource == null) return Map.of();
            var entries = Codec.JSON.readValue(resource, new TypeReference<Map<String, Rules>>() {});
            for (var entry : entries.entrySet()) {
                var rules = entry.getValue();
                if (!entry.getKey().matches("[A-Z][A-Z0-9_]{0,31}") || rules.marker() == null || rules.marker().isBlank()
                        || rules.versionSql() == null || rules.sourceIdentitySql() == null
                        || (rules.captureVersion() == null) != (rules.captureAddressError() == null)
                        || (rules.primarySql() == null) != (rules.primaryFailure() == null))
                    throw new IllegalStateException("MYSQL_COMPATIBILITY_INVALID");
            }
            return Map.copyOf(entries);
        } catch (IOException invalid) {
            throw new IllegalStateException("MYSQL_COMPATIBILITY_INVALID", invalid);
        }
    }
}
