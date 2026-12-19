package io.github.rivomesh.platform;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.Model;
import io.github.rivomesh.validation.ValidationRetention;

import java.io.IOException;
import java.util.List;

/** The runtime settings that can be staged on an individual node. */
record NodeRuntimeSettings(int maxTasks, int maxRunningTasks, int workerHeapMiB, int controlThreads, long pollMillis,
                int validationRetentionMinimumDays, int auditMaxEvents,
                boolean autoStart, boolean validationArchiveReclaim,
                @JsonInclude(JsonInclude.Include.NON_NULL) BrowserEntry browserEntry) {
    private static final List<String> INTEGER_FIELDS = List.of(
            "maxTasks", "maxRunningTasks", "workerHeapMiB", "controlThreads",
            "validationRetentionMinimumDays", "auditMaxEvents");

    record BrowserEntry(String publicOrigin, boolean secureCookie,
                        @JsonInclude(JsonInclude.Include.NON_DEFAULT) boolean allowDirectAccess,
                        @JsonInclude(JsonInclude.Include.NON_DEFAULT) boolean allowInsecureHttp) {
        BrowserEntry(String publicOrigin, boolean secureCookie, boolean allowDirectAccess) {
            this(publicOrigin, secureCookie, allowDirectAccess, false);
        }
        BrowserEntry(String publicOrigin, boolean secureCookie) { this(publicOrigin, secureCookie, false); }

        static BrowserEntry read(PlatformConfig config) {
            return new BrowserEntry(config.sessions.publicOrigin, config.sessions.secureCookie, config.sessions.allowDirectAccess, config.sessions.allowInsecureHttp);
        }

        void validate(boolean clustered) {
            validate(clustered, allowInsecureHttp);
        }

        void validate(boolean clustered, boolean explicitHttp) {
            var sessions = new PlatformConfig.Sessions();
            apply(sessions);
            sessions.allowInsecureHttp = explicitHttp;
            if (secureCookie && explicitHttp || clustered && (!secureCookie && !explicitHttp || publicOrigin == null)
                    || (!secureCookie || allowDirectAccess) && publicOrigin == null
                    || publicOrigin != null && !OidcBrowserLogin.validBrowserOrigin(sessions, !clustered)) {
                throw new IllegalArgumentException(clustered
                        ? "RATIS_SETTINGS_BROWSER_ENTRY_INVALID" : "NODE_SETTINGS_BROWSER_ENTRY_INVALID");
            }
        }

        String callbackUrl(int standalonePort) {
            if (publicOrigin != null) return ConsoleAddress.parse(publicOrigin, secureCookie).publicUrl(OidcBrowserLogin.CALLBACK);
            return !secureCookie && standalonePort > 0
                    ? "http://127.0.0.1:" + standalonePort + OidcBrowserLogin.CALLBACK : null;
        }

        void apply(PlatformConfig.Sessions sessions) {
            sessions.publicOrigin = publicOrigin;
            sessions.secureCookie = secureCookie;
            sessions.allowDirectAccess = allowDirectAccess;
            sessions.allowInsecureHttp = allowInsecureHttp;
        }
    }

    static NodeRuntimeSettings read(PlatformConfig config) {
        return new NodeRuntimeSettings(config.maxTasks, config.maxRunningTasks, config.workerHeapMiB, config.controlThreads,
                config.pollMillis, config.validationRetentionMinimumDays, config.auditMaxEvents,
                config.autoStart, config.validationArchiveReclaim, null);
    }

    static NodeRuntimeSettings parse(JsonNode input, String error) throws IOException {
        JsonNode browser = input == null ? null : input.get("browserEntry");
        if (input == null || !input.isObject() || input.size() != INTEGER_FIELDS.size() + 3 + (browser == null ? 0 : 1)
                || !input.path("pollMillis").isIntegralNumber() || !input.path("pollMillis").canConvertToLong()
                || !input.path("autoStart").isBoolean() || !input.path("validationArchiveReclaim").isBoolean()) {
            throw new IllegalArgumentException(error);
        }
        for (String field : INTEGER_FIELDS) {
            if (!input.path(field).isIntegralNumber() || !input.path(field).canConvertToInt()) {
                throw new IllegalArgumentException(error);
            }
        }
        if (browser != null && (!browser.isObject() || browser.size() != 2
                + (browser.has("allowDirectAccess") ? 1 : 0) + (browser.has("allowInsecureHttp") ? 1 : 0)
                || browser.has("allowInsecureHttp") && !browser.get("allowInsecureHttp").isBoolean()
                || browser.has("allowDirectAccess") && !browser.get("allowDirectAccess").isBoolean()
                || !browser.path("secureCookie").isBoolean()
                || !(browser.path("publicOrigin").isTextual() || browser.path("publicOrigin").isNull()))) {
            throw new IllegalArgumentException(error);
        }
        var settings = Model.JSON.treeToValue(input, NodeRuntimeSettings.class);
        settings.validate(error);
        return settings;
    }

    void requireOperationalChange(NodeRuntimeSettings current) {
        if (browserEntry != null || auditMaxEvents != current.auditMaxEvents
                || validationRetentionMinimumDays != current.validationRetentionMinimumDays
                || validationArchiveReclaim != current.validationArchiveReclaim) {
            throw new SecurityException("FORBIDDEN");
        }
    }

    void validate(String error) {
        if (maxTasks < 1 || maxTasks > 200 || maxRunningTasks < 1 || maxRunningTasks > maxTasks
                || workerHeapMiB < 64 || workerHeapMiB > 65536 || controlThreads < 1 || controlThreads > 32
                || pollMillis < 100 || validationRetentionMinimumDays < 0
                || auditMaxEvents < 1000 || auditMaxEvents > 10000000
                || validationRetentionMinimumDays > ValidationRetention.MAXIMUM_DAYS) {
            throw new IllegalArgumentException(error);
        }
    }

    NodeRuntimeSettings withBrowserEntry(BrowserEntry entry) {
        return new NodeRuntimeSettings(maxTasks, maxRunningTasks, workerHeapMiB, controlThreads, pollMillis,
                validationRetentionMinimumDays, auditMaxEvents, autoStart, validationArchiveReclaim, entry);
    }

    NodeRuntimeSettings inheritBrowserEntry(NodeRuntimeSettings previous) {
        return browserEntry == null && previous != null ? withBrowserEntry(previous.browserEntry()) : this;
    }

    boolean matches(PlatformConfig config) {
        return withBrowserEntry(null).equals(read(config))
                && (browserEntry == null || browserEntry.equals(BrowserEntry.read(config)));
    }

    void apply(PlatformConfig config) {
        config.maxTasks = maxTasks;
        config.maxRunningTasks = maxRunningTasks;
        config.workerHeapMiB = workerHeapMiB;
        config.controlThreads = controlThreads;
        config.pollMillis = pollMillis;
        config.validationRetentionMinimumDays = validationRetentionMinimumDays;
        config.auditMaxEvents = auditMaxEvents;
        config.validationArchiveReclaim = validationArchiveReclaim;
        config.autoStart = autoStart;
        if (browserEntry != null) browserEntry.apply(config.sessions);
    }
}
