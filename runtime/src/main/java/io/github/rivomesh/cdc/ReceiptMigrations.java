package io.github.rivomesh.cdc;

import com.fasterxml.jackson.core.type.TypeReference;
import io.github.rivomesh.api.JdbcReceiptMigration;

import java.io.IOException;
import java.util.Map;

/** Resolves the persisted command and hold vocabulary independently of the installed native driver. */
public final class ReceiptMigrations {
    record Profile(String reviewPrefix, String migrationPrefix, String layoutReviewRequired, String catalogUnavailable,
                   String markerTable, String prepareCommand, String applyCommand, String operatorManual) {
        String code(String suffix) { return migrationPrefix + "_" + suffix; }
    }

    public record Command(String product, boolean apply, String usageError) {}

    private static final Map<String, Profile> PROFILES = read();

    private ReceiptMigrations() {}

    static Profile profile(String product) { return product == null ? null : PROFILES.get(product); }

    public static boolean supports(String product) { return profile(product) != null; }

    static JdbcReceiptMigration dialect(String product) {
        var dialect = JdbcVendorProfiles.require(product).receiptMigration();
        if (dialect == null) throw new IllegalStateException("JDBC_RECEIPT_MIGRATION_NOT_INSTALLED");
        return dialect;
    }

    public static Command command(String name) {
        for (var entry : PROFILES.entrySet()) {
            var profile = entry.getValue();
            if (profile.prepareCommand().equals(name)) return new Command(entry.getKey(), false, profile.code("PLAN_USAGE"));
            if (profile.applyCommand().equals(name)) return new Command(entry.getKey(), true, profile.code("APPLY_USAGE"));
        }
        return null;
    }

    public static String usage() {
        return PROFILES.values().stream().map(profile ->
                profile.prepareCommand() + " config.yml targetId --export-plan plan.json; "
                        + profile.applyCommand() + " config.yml targetId --plan plan.json --expect-plan-sha256 digest --confirm-offline-exclusive-writers")
                .collect(java.util.stream.Collectors.joining("; "));
    }

    static void requireInactive(Map<String, Object> row) {
        if (!"MAINTENANCE".equals(row.get("state")) || !(row.get("errorCode") instanceof String code)) return;
        for (var profile : PROFILES.values()) {
            if (code.startsWith(profile.migrationPrefix() + "_")) throw new IllegalStateException(profile.code("ACTIVE"));
        }
    }

    public static boolean legacyOperatorManualPath(String path) {
        return PROFILES.values().stream().map(Profile::operatorManual).filter(java.util.Objects::nonNull)
                .anyMatch(manual -> path.equals("/operations/en/" + manual + ".md")
                        || path.equals("/operations/zh-CN/" + manual + ".md"));
    }

    public static boolean publicLayoutError(String code) {
        return code != null && PROFILES.values().stream()
                .anyMatch(profile -> code.equals(profile.layoutReviewRequired()) || code.equals(profile.catalogUnavailable()));
    }

    private static Map<String, Profile> read() {
        try (var resource = ReceiptMigrations.class.getResourceAsStream("/META-INF/rivomesh/jdbc-receipt-migration-v1.json")) {
            if (resource == null) return Map.of();
            var profiles = Codec.JSON.readValue(resource, new TypeReference<Map<String, Profile>>() {});
            var commands = new java.util.HashSet<String>();
            var prefixes = new java.util.HashSet<String>();
            for (var entry : profiles.entrySet()) {
                var profile = entry.getValue();
                if (!MessageConnectors.productId(entry.getKey()) || !prefixes.add(profile.migrationPrefix())
                        || !profile.reviewPrefix().matches("[A-Z][A-Z0-9_]{0,63}")
                        || !profile.migrationPrefix().matches("[A-Z][A-Z0-9_]{0,63}")
                        || !profile.layoutReviewRequired().matches("[A-Z][A-Z0-9_]{0,63}")
                        || !profile.catalogUnavailable().matches("[A-Z][A-Z0-9_]{0,63}")
                        || profile.operatorManual() != null && !profile.operatorManual().matches("[a-z0-9-]{1,64}")
                        || !profile.markerTable().matches("[a-z][a-z0-9_]{0,63}")
                        || !profile.prepareCommand().matches("[a-z][a-z0-9-]{0,63}") || !commands.add(profile.prepareCommand())
                        || !profile.applyCommand().matches("[a-z][a-z0-9-]{0,63}") || !commands.add(profile.applyCommand()))
                    throw new IllegalStateException("JDBC_RECEIPT_MIGRATION_PROFILE_INVALID");
            }
            return Map.copyOf(profiles);
        } catch (IOException | NullPointerException invalid) {
            throw new IllegalStateException("JDBC_RECEIPT_MIGRATION_PROFILE_INVALID", invalid);
        }
    }
}
