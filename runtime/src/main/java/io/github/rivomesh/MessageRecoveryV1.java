package io.github.rivomesh;

import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import io.github.rivomesh.cdc.Codec;

import java.io.IOException;
import java.util.Map;
import java.util.regex.Pattern;

/** Resolves the names persisted by the original message recovery format. */
public final class MessageRecoveryV1 {
    private record Descriptor(Map<String,String> names, Map<String,String> properties, String publicErrorPattern) {}

    private static final Descriptor UNINSTALLED = new Descriptor(Map.of(), Map.of(), "(?!)");
    private static final Descriptor DESCRIPTOR = read();
    private static final Pattern PUBLIC_ERROR = Pattern.compile(DESCRIPTOR.publicErrorPattern());

    private MessageRecoveryV1() {}

    public static String name(String key) {
        if (DESCRIPTOR == UNINSTALLED) return key;
        String value = DESCRIPTOR.names().get(key);
        if (value == null || value.isBlank()) throw new IllegalStateException("MESSAGE_RECOVERY_V1_NAME_MISSING");
        return value;
    }

    public static String code(String suffix) { return (DESCRIPTOR == UNINSTALLED ? "MESSAGE_" : name("ERROR_PREFIX")) + suffix; }

    private static Descriptor read() {
        try (var input = MessageRecoveryV1.class.getResourceAsStream("/META-INF/rivomesh/message-recovery-v1.json")) {
            // The host still serves unrelated tasks when the legacy product catalog is absent.
            if (input == null) return UNINSTALLED;
            var descriptor = Codec.JSON.readValue(input, Descriptor.class);
            return new Descriptor(Map.copyOf(descriptor.names()), Map.copyOf(descriptor.properties()), descriptor.publicErrorPattern());
        } catch (IOException invalid) {
            throw new IllegalStateException("MESSAGE_RECOVERY_V1_CATALOG_INVALID", invalid);
        }
    }

    public static final String CONFIGURATION_VERSION_PROPERTY = name("CONFIGURATION_VERSION_PROPERTY");
    public static final String FIXED_ROUTES_PROPERTY = name("FIXED_ROUTES_PROPERTY");
    public static final String HISTORY_ORIGIN_AUTHORITY_CHANGED = name("HISTORY_ORIGIN_AUTHORITY_CHANGED");
    public static final String HISTORY_ORIGIN_CONTROL_TABLE_INVALID = name("HISTORY_ORIGIN_CONTROL_TABLE_INVALID");
    public static final String HISTORY_ORIGIN_CREATE_ONLY = name("HISTORY_ORIGIN_CREATE_ONLY");
    public static final String HISTORY_ORIGIN_CREATE_REQUIRED = name("HISTORY_ORIGIN_CREATE_REQUIRED");
    public static final String HISTORY_ORIGIN_MANAGED_GRANT_REQUIRED = name("HISTORY_ORIGIN_MANAGED_GRANT_REQUIRED");
    public static final String HISTORY_PROPERTY = name("HISTORY_PROPERTY");
    public static final String HISTORY_TABLE_PHYSICAL = name("HISTORY_TABLE_PHYSICAL");
    public static final String NOTICE_APPROVAL_COMMAND = name("NOTICE_APPROVAL_COMMAND");
    public static final String NOTICE_APPROVAL_PROPERTY = name("NOTICE_APPROVAL_PROPERTY");
    public static final String NOTICE_APPROVAL_RECORD_REQUIRED = name("NOTICE_APPROVAL_RECORD_REQUIRED");
    public static final String NOTICE_CATALOG_PROBE_COMMAND = name("NOTICE_CATALOG_PROBE_COMMAND");
    public static final String NOTICE_DISPATCH_COMMAND = name("NOTICE_DISPATCH_COMMAND");
    public static final String NOTICE_ORIGINAL_DISPATCH_REQUIRED = name("NOTICE_ORIGINAL_DISPATCH_REQUIRED");
    public static final String NOTICE_PLAN_COMMAND = name("NOTICE_PLAN_COMMAND");
    public static final String NOTICE_PREDECESSOR_PROPERTY = name("NOTICE_PREDECESSOR_PROPERTY");
    public static final String NOTICE_PREFLIGHT_COMMAND = name("NOTICE_PREFLIGHT_COMMAND");
    public static final String NOTICE_RECEIPT_PROPERTY = name("NOTICE_RECEIPT_PROPERTY");
    public static final String NOTICE_REQUEST_INVALID = name("NOTICE_REQUEST_INVALID");
    public static final String NOTICE_RESERVATION_CREATE_ONLY = name("NOTICE_RESERVATION_CREATE_ONLY");
    public static final String NOTICE_SENDER_BLOCKED = name("NOTICE_SENDER_BLOCKED");
    public static final String NOTICE_WRITERS_PROPERTY = name("NOTICE_WRITERS_PROPERTY");
    public static final String NOTICE_WRITER_CONFIG_INVALID = name("NOTICE_WRITER_CONFIG_INVALID");
    public static final String OWNERSHIP_EVIDENCE_PROPERTY = name("OWNERSHIP_EVIDENCE_PROPERTY");
    public static final String PHYSICAL_CONFIGURATION_NOT_ACTIVE = name("PHYSICAL_CONFIGURATION_NOT_ACTIVE");
    public static final String PHYSICAL_RECEIPT_SCOPE_CHANGED = name("PHYSICAL_RECEIPT_SCOPE_CHANGED");
    public static final String PHYSICAL_WORKER_PROJECTION_CHANGED = name("PHYSICAL_WORKER_PROJECTION_CHANGED");
    public static final String PUBLICATION_RECEIPT_COMMAND = name("PUBLICATION_RECEIPT_COMMAND");
    public static final String RATIS_FIXED_MESSAGE_PROFILE_REQUIRED = name("RATIS_FIXED_MESSAGE_PROFILE_REQUIRED");
    public static final String RECOVERY_OBSERVATION_INVALID = name("RECOVERY_OBSERVATION_INVALID");
    public static final String RECOVERY_OBSERVATION_REQUIRED = name("RECOVERY_OBSERVATION_REQUIRED");
    public static final String RECOVERY_REQUEST_INVALID = name("RECOVERY_REQUEST_INVALID");
    public static final String RECOVERY_REQUIRES_PIPELINE_PAUSED = name("RECOVERY_REQUIRES_PIPELINE_PAUSED");
    public static final String RECOVERY_TARGET_UNSUPPORTED = name("RECOVERY_TARGET_UNSUPPORTED");
    public static final String REVIEW_ACTION = name("REVIEW_ACTION");
    public static final String REVIEW_CLI_COMMAND = name("REVIEW_CLI_COMMAND");
    public static final String REVIEW_PROPERTY = name("REVIEW_PROPERTY");
    public static final String SKIP_REASON_PROPERTY = name("SKIP_REASON_PROPERTY");
    public static final String TERMINAL_FLAG_PROPERTY = name("TERMINAL_FLAG_PROPERTY");
    public static final String TERMINAL_NOTICE_PROPERTY = name("TERMINAL_NOTICE_PROPERTY");

    /** Preserve declaration order and historical names in the signature input. */
    public static final class PropertyNames extends PropertyNamingStrategies.NamingBase {
        @Override public String translate(String name) { return DESCRIPTOR.properties().getOrDefault(name, name); }
    }

    public static boolean publicError(String code) { return PUBLIC_ERROR.matcher(code).matches(); }
}
