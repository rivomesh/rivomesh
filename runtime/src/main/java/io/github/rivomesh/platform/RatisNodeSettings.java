package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.Model;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.UUID;
import java.util.function.Supplier;

import static io.github.rivomesh.platform.RatisControlStore.Change;
import static io.github.rivomesh.platform.RatisControlStore.Mutation;
import static io.github.rivomesh.platform.RatisControlStore.Status;
import static io.github.rivomesh.platform.RatisControlStore.Value;

/** Approved per-member settings are staged on their original volume and applied on restart. */
final class RatisNodeSettings {
    private static final String FILE = "ratis-node-settings.json";
    private final PlatformConfig config;
    private final TaskService tasks;
    private final RatisNodeDirectory nodes;
    private final RatisControlStore state;
    private final Supplier<ControlStore.Lease> lease;
    private final RatisCommandAudit audit;
    private final RatisDeploymentProfiles profiles;
    private String reportedIncarnation;
    private String reportedBrowser;

    record Release(String node, String directory, String revision, String baseRevision, String operation,
                   String actor, NodeRuntimeSettings settings) {}
    record Observation(String incarnation, String staged, String applied, NodeRuntimeSettings effective, String problem,
                       RatisDeploymentCredentials.PublicIdentity credentials, boolean validationArchiveConfigured,
                       String deploymentDigest, NodeRuntimeSettings.BrowserEntry browserEntry,
                       String browserStaged, String browserApplied) {}

    RatisNodeSettings(PlatformConfig config, TaskService tasks, RatisNodeDirectory nodes,
                      Supplier<ControlStore.Lease> lease) {
        this.config = config;
        this.tasks = tasks;
        this.nodes = nodes;
        this.lease = lease;
        state = nodes.controlStore();
        audit = new RatisCommandAudit(state, config.cluster.id);
        profiles = new RatisDeploymentProfiles(config.cluster, nodes);
    }

    Map<String,Object> status(String nodeId, AccessControl.Principal actor) throws IOException {
        var principal = authorize(nodeId, actor, false);
        var revision = get(state.value(releaseKey(nodeId)), Release.class);
        var observation = get(state.value(observationKey(nodeId)), Observation.class);
        var member = nodes.liveRecoveryNode(nodeId);
        var result = new LinkedHashMap<String,Object>();
        result.put("revision", revision == null ? "" : revision.revision());
        result.put("active", observation != null && member.incarnation.equals(observation.incarnation()));
        if (observation != null && member.incarnation.equals(observation.incarnation())) {
            result.put("effective", observation.effective());
            if (principal.administers() && observation.browserEntry() != null) {
                result.put("browserEntry", observation.browserEntry());
                result.put("callbackUrl", observation.browserEntry().callbackUrl(0));
            }
            if (principal.administers() && observation.credentials() != null) result.put("credentials", observation.credentials());
            result.put("validationArchiveConfigured", observation.validationArchiveConfigured());
            if (principal.administers() && observation.deploymentDigest() != null) {
                result.put("deployment", profiles.status(member, observation.deploymentDigest()));
            }
            if (observation.problem() != null) result.put("problem", observation.problem());
        }
        if (revision != null && member.ownerDirectoryId.equals(revision.directory())) {
            result.put("published", revision.settings().withBrowserEntry(null));
            result.put("operation", revision.operation());
            result.put("phase", observation == null || !member.incarnation.equals(observation.incarnation()) ? "PUBLISHED"
                    : revision.revision().equals(observation.applied()) ? "APPLIED"
                    : revision.revision().equals(observation.staged()) ? "RESTART_REQUIRED" : "PUBLISHED");
        }
        return result;
    }

    Map<String,Object> reviewDeployment(String nodeId, JsonNode input, String requestId,
                                        AccessControl.Principal actor) throws IOException {
        authorize(nodeId, actor, true);
        var member = nodes.liveRecoveryNode(nodeId);
        var observation = get(state.value(observationKey(nodeId)), Observation.class);
        if (observation == null || !member.incarnation.equals(observation.incarnation()) || observation.deploymentDigest() == null) {
            throw new TaskService.Conflict("RATIS_SETTINGS_OBSERVATION_REQUIRED");
        }
        return profiles.review(member, observation.deploymentDigest(), input, requestId, actor, lease.get());
    }

    Map<String,Object> reviewCredentials(String nodeId, JsonNode input, AccessControl.Principal actor) throws IOException {
        authorize(nodeId, actor, true);
        var member = nodes.liveRecoveryNode(nodeId);
        var observation = get(state.value(observationKey(nodeId)), Observation.class);
        if (observation == null || observation.credentials() == null || !member.incarnation.equals(observation.incarnation())) {
            throw new TaskService.Conflict("RATIS_SETTINGS_OBSERVATION_REQUIRED");
        }
        var result = RatisDeploymentCredentials.review(observation.credentials(), input);
        result.put("nodeId", member.id);
        result.put("registration", member.incarnation);
        return result;
    }

    Map<String,Object> change(String nodeId, JsonNode input, String requestId, boolean publish,
                              AccessControl.Principal actor) throws IOException {
        var principal = authorize(nodeId, actor, false);
        var requested = NodeRuntimeSettings.parse(input.get("settings"), "RATIS_SETTINGS_INVALID");
        if (requested.browserEntry() != null) throw new SecurityException("FORBIDDEN");
        String expected = input.path("expectedRevision").textValue();
        if (input.size() != 2 || expected == null || !expected.isEmpty()
                && !expected.matches("[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}")
                || publish && (requestId == null || !requestId.matches("[A-Za-z0-9_-]{8,128}"))) {
            throw new IllegalArgumentException("RATIS_SETTINGS_INVALID");
        }
        String key = releaseKey(nodeId);
        String receipt = publish ? "node-settings/operation/" + AuditStore.hash(nodeId + "\n" + requestId) : null;
        for (int attempt = 0; attempt < 8; attempt++) {
            var member = nodes.liveRecoveryNode(nodeId);
            if (publish) {
                var earlier = get(state.value(receipt), Release.class);
                if (earlier != null) {
                    if (!earlier.directory().equals(member.ownerDirectoryId) || !earlier.baseRevision().equals(expected)
                            || !earlier.settings().equals(requested.inheritBrowserEntry(earlier.settings())) || !earlier.actor().equals(actor.id)) {
                        throw new TaskService.Conflict("RATIS_SETTINGS_REQUEST_REUSED");
                    }
                    return Map.of("revision", earlier.revision(), "operation", requestId, "phase", "PUBLISHED");
                }
            }
            var version = state.value(key);
            var previous = get(version, Release.class);
            String latest = previous == null ? "" : previous.revision();
            if (!expected.equals(latest)) throw new TaskService.Conflict("RATIS_SETTINGS_CHANGED");
            var observed = get(state.value(observationKey(nodeId)), Observation.class);
            if (observed == null || !member.incarnation.equals(observed.incarnation())) {
                throw new TaskService.Conflict("RATIS_SETTINGS_OBSERVATION_REQUIRED");
            }
            var settings = requested.inheritBrowserEntry(previous == null ? null : previous.settings());
            if (settings.validationArchiveReclaim() && !observed.validationArchiveConfigured()) {
                throw new TaskService.Conflict("RATIS_SETTINGS_VALIDATION_ARCHIVE_REQUIRED");
            }
            var destination = nodes.settingCapacityGuard(member, settings.maxTasks());
            var baseline = previous == null ? observed.effective() : previous.settings();
            if (!principal.administers()) requested.requireOperationalChange(baseline);
            if (settings.equals(baseline) || previous == null
                    && settings.withBrowserEntry(null).equals(baseline)
                    && java.util.Objects.equals(settings.browserEntry(), observed.browserEntry())) {
                throw new TaskService.Conflict("RATIS_SETTINGS_UNCHANGED");
            }
            if (!publish) return TaskService.nodeSettingsPreview(latest,
                    principal.administers() ? settings : settings.withBrowserEntry(null), true, 0);
            authorize(nodeId, actor, false);
            var release = new Release(nodeId, member.ownerDirectoryId, UUID.randomUUID().toString(), latest,
                    requestId, actor.id, settings);
            String payload = Model.JSON.writeValueAsString(release);
            var changes = new ArrayList<Change>();
            changes.add(new Change(key, version.revision(), payload));
            changes.add(new Change(receipt, 0, payload));
            var issuer = nodes.registrationGuard(lease.get());
            changes.add(issuer.key().equals(destination.key()) ? destination : issuer);
            if (!issuer.key().equals(destination.key())) changes.add(destination);
            if (!principal.administers()) {
                var guard = tasks.guardManagedAccess(principal);
                if (guard == null) throw new SecurityException("FORBIDDEN");
                changes.add(guard);
            }
            var event = new AuditStore.Event();
            event.kind = "COMMAND";
            event.correlation = release.revision();
            event.clientRequestHash = AuditStore.hash(requestId);
            event.actorId = actor.id;
            event.actorRole = actor.role.name();
            event.subjectId = nodeId;
            event.action = "RATIS_NODE_SETTINGS";
            event.status = "PUBLISHED";
            event.code = "RATIS_SETTINGS_PUBLISHED";
            changes.addAll(audit.append(event));
            if (state.mutate(new Mutation(UUID.randomUUID(), changes)).status() == Status.APPLIED) {
                return Map.of("revision", release.revision(), "operation", requestId, "phase", "PUBLISHED");
            }
        }
        throw new ControlStore.Unavailable();
    }

    private static final String ENTRY = "browser-entry/release";
    private static final String ENTRY_FILE = "ratis-browser-entry.json";
    record BrowserRelease(String revision, String baseRevision, String actor, NodeRuntimeSettings.BrowserEntry entry,
                          boolean allowInsecureHttp) {
        void validate() {
            if (allowInsecureHttp == entry.secureCookie())
                throw new IllegalArgumentException("RATIS_SETTINGS_BROWSER_ENTRY_INVALID");
            entry.validate(true, allowInsecureHttp);
        }
    }

    Map<String,Object> browserEntry(JsonNode input, String requestId, boolean publish,
                                    AccessControl.Principal actor) throws IOException {
        var principal = tasks.currentPrincipal(actor);
        if (!principal.administers() || principal.tenantScope != null) throw new SecurityException("FORBIDDEN");
        lease.get();
        if (input == null && !publish) return browserStatus();
        return publishBrowser(input, requestId, publish, principal);
    }

    private Map<String,Object> browserStatus() throws IOException {
        var release = get(state.value(ENTRY), BrowserRelease.class);
        var result = new LinkedHashMap<String,Object>();
        result.put("revision", release == null ? "" : release.revision());
        var active = NodeRuntimeSettings.BrowserEntry.read(config);
        result.put("effective", active);
        result.put("callbackUrl", active.callbackUrl(0));
        if (release != null) {
            var entry = release.entry();
            result.put("published", new NodeRuntimeSettings.BrowserEntry(entry.publicOrigin(), entry.secureCookie(),
                    entry.allowDirectAccess(), release.allowInsecureHttp()));
        }
        var rows = new ArrayList<Map<String,Object>>();
        String after = "";
        do {
            var page = nodes.page(after, 50);
            for (var item : (List<?>) page.get("nodes")) {
                var member = (Map<?,?>) item;
                var id = (String) member.get("id");
                var row = new LinkedHashMap<String,Object>();
                row.put("id", id);
                var observed = get(state.value(observationKey(id)), Observation.class);
                String phase = "OFFLINE";
                if ("HEALTHY".equals(member.get("state"))) {
                    phase = "PUBLISHED";
                    if (observed != null && nodes.liveRecoveryNode(id).incarnation.equals(observed.incarnation())) {
                        row.put("effective", observed.browserEntry());
                        phase = release == null ? "DEFAULT"
                                : release.revision().equals(observed.browserApplied()) ? "APPLIED"
                                : release.revision().equals(observed.browserStaged()) ? "RESTART_REQUIRED" : "PUBLISHED";
                    }
                }
                row.put("phase", phase);
                rows.add(row);
            }
            after = (String) page.get("next");
        } while (after != null);
        result.put("nodes", rows);
        return result;
    }

    private Map<String,Object> publishBrowser(JsonNode input, String requestId, boolean publish,
                                               AccessControl.Principal principal) throws IOException {
        if (input == null || input.size() != (input.has("allowDirectAccess") ? 5 : 4)
                || input.has("allowDirectAccess") && !input.get("allowDirectAccess").isBoolean()
                || !input.path("expectedRevision").isTextual()
                || !input.path("publicOrigin").isTextual() || !input.path("secureCookie").isBoolean()
                || !input.path("allowInsecureHttp").isBoolean() || !config.sessions.enabled
                || publish && (requestId == null || !requestId.matches("[A-Za-z0-9_-]{8,128}")))
            throw new IllegalArgumentException("RATIS_SETTINGS_INVALID");
        var entry = new NodeRuntimeSettings.BrowserEntry(input.get("publicOrigin").textValue(), input.get("secureCookie").booleanValue(),
                input.path("allowDirectAccess").booleanValue());
        var expected = input.get("expectedRevision").textValue();
        var release = new BrowserRelease(UUID.randomUUID().toString(), expected, principal.id, entry, input.get("allowInsecureHttp").booleanValue());
        release.validate();
        String receipt = publish ? "browser-entry/operation/" + AuditStore.hash(requestId) : null;
        for (int attempt = 0; attempt < 8; attempt++) {
            if (publish) {
                var prior = get(state.value(receipt), BrowserRelease.class);
                if (prior != null) {
                    if (!prior.actor().equals(principal.id) || !prior.baseRevision().equals(expected) || !prior.entry().equals(entry))
                        throw new TaskService.Conflict("RATIS_SETTINGS_REQUEST_REUSED");
                    return Map.of("revision", prior.revision(), "phase", "PUBLISHED");
                }
            }
            var before = state.value(ENTRY);
            var previous = get(before, BrowserRelease.class);
            if (!expected.equals(previous == null ? "" : previous.revision()))
                throw new TaskService.Conflict("RATIS_SETTINGS_CHANGED");
            if (previous != null && previous.entry().equals(entry)) throw new TaskService.Conflict("RATIS_SETTINGS_UNCHANGED");
            if (!publish) return Map.of("callbackUrl", entry.callbackUrl(0), "phase", "RESTART_REQUIRED");
            var payload = Model.JSON.writeValueAsString(release);
            var changes = new ArrayList<Change>();
            changes.add(new Change(ENTRY, before.revision(), payload));
            changes.add(new Change(receipt, 0, payload));
            changes.add(nodes.registrationGuard(lease.get()));
            var guard = tasks.guardManagedAccess(principal);
            if (guard != null) changes.add(guard);
            var event = new AuditStore.Event();
            event.kind = "COMMAND";
            event.correlation = release.revision();
            event.clientRequestHash = AuditStore.hash(requestId);
            event.actorId = principal.id;
            event.actorRole = principal.role.name();
            event.subjectId = config.cluster.id;
            event.action = "RATIS_BROWSER_ENTRY";
            event.status = "PUBLISHED";
            event.code = "RATIS_SETTINGS_PUBLISHED";
            changes.addAll(audit.append(event));
            if (state.mutate(new Mutation(UUID.randomUUID(), changes)).status() == Status.APPLIED)
                return Map.of("revision", release.revision(), "phase", "PUBLISHED");
        }
        throw new ControlStore.Unavailable();
    }

    private static ControlCipher entryCipher(PlatformConfig config) {
        return new ControlCipher(config.cluster.ratis.commandKey, config.cluster.id, "ratis-browser-entry");
    }

    private String stagedEntry;
    private String stageEntry(ControlStore.Lease current, String directory) throws IOException {
        var release = get(state.value(ENTRY), BrowserRelease.class);
        if (release == null || release.revision().equals(config.ratisBrowserRevision)) return null;
        if (!release.revision().equals(stagedEntry)) {
            release.validate();
            nodes.registrationGuard(current);
            String sealed = entryCipher(config).seal(directory + "/" + current.nodeId, Model.JSON.writeValueAsString(release));
            PrivateFiles.write(Path.of(config.dataDirectory).resolve(ENTRY_FILE), sealed.getBytes(StandardCharsets.US_ASCII));
            stagedEntry = release.revision();
        }
        return stagedEntry;
    }

    void stage() throws IOException {
        var current = lease.get();
        String node = current.nodeId;
        String directory = tasks.ownerDirectoryIdentity();
        String applied = config.ratisSettingsRevision;
        var published = get(state.value(releaseKey(node)), Release.class);
        String browserStaged = stageEntry(current, directory);
        if (published == null && current.incarnation.equals(reportedIncarnation)
                && java.util.Objects.equals(browserStaged, reportedBrowser)) return;
        String staged = null, problem = null;
        if (published != null && published.directory().equals(directory) && !published.revision().equals(applied)) {
            if (published.settings().maxTasks() < tasks.nodeObservations().size()) {
                problem = "RATIS_SETTINGS_TASK_LIMIT";
            } else if (published.settings().validationArchiveReclaim() && config.validationArchiveDirectory == null) {
                problem = "RATIS_SETTINGS_VALIDATION_ARCHIVE_REQUIRED";
            } else {
                var release = Model.JSON.writeValueAsString(published);
                var boundCipher = cipher(config);
                var file = Path.of(config.dataDirectory).resolve(FILE);
                if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)
                        || !release.equals(boundCipher.open(directory,
                        new String(PrivateFiles.read(file, 16 * 1024), StandardCharsets.US_ASCII)))) {
                    nodes.registrationGuard(current);
                    PrivateFiles.write(file, boundCipher.seal(directory, release).getBytes(StandardCharsets.US_ASCII));
                }
                staged = published.revision();
            }
        }
        var observed = new Observation(current.incarnation, staged, applied, NodeRuntimeSettings.read(config), problem,
                config.cluster.ratis.runtimeCredentials.identity(), config.validationArchiveDirectory != null, config.deploymentDigest,
                NodeRuntimeSettings.BrowserEntry.read(config), browserStaged, config.ratisBrowserRevision);
        String key = observationKey(node);
        var before = state.value(key);
        if (observed.equals(get(before, Observation.class))) return;
        var result = state.mutate(new Mutation(UUID.randomUUID(), List.of(nodes.registrationGuard(current),
                new Change(key, before.revision(), Model.JSON.writeValueAsString(observed)))));
        if (result.status() == Status.APPLIED) {
            reportedIncarnation = current.incarnation;
            reportedBrowser = browserStaged;
        }
    }

    static void load(PlatformConfig config) throws IOException {
        Path volume = Path.of(config.dataDirectory), file = volume.resolve(FILE);
        Path browser = volume.resolve(ENTRY_FILE);
        boolean hasBrowser = Files.exists(browser, LinkOption.NOFOLLOW_LINKS);
        boolean hasNode = Files.exists(file, LinkOption.NOFOLLOW_LINKS);
        if (!hasBrowser && !hasNode) return;
        if (config.cluster == null || config.cluster.ratis == null || config.cluster.ratis.commandKey == null
                || hasNode && !Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)
                || hasBrowser && !Files.isRegularFile(browser, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("RATIS_SETTINGS_STATE_INVALID");
        }
        var idFile = volume.resolve("owner-directory-id");
        if (!Files.isRegularFile(idFile, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("RATIS_SETTINGS_STATE_INVALID");
        }
        String directory = new String(PrivateFiles.read(idFile, 100), StandardCharsets.US_ASCII).trim();
        if (hasBrowser) {
            var ciphertext = new String(PrivateFiles.read(browser, 16 * 1024), StandardCharsets.US_ASCII);
            var global = Model.JSON.readValue(entryCipher(config).open(directory + "/" + config.cluster.nodeId, ciphertext), BrowserRelease.class);
            global.validate();
            global.entry().apply(config.sessions);
            config.sessions.allowInsecureHttp = global.allowInsecureHttp();
            config.ratisBrowserRevision = global.revision();
        }
        if (!hasNode) return;
        String sealed = new String(PrivateFiles.read(file, 16 * 1024), StandardCharsets.US_ASCII);
        var release = Model.JSON.readValue(cipher(config).open(directory, sealed), Release.class);
        if (!directory.equals(release.directory()) || !config.cluster.nodeId.equals(release.node())) {
            throw new IOException("RATIS_SETTINGS_STATE_INVALID");
        }
        release.settings().validate("RATIS_SETTINGS_INVALID");
        var settings = hasBrowser ? release.settings().withBrowserEntry(null) : release.settings();
        if (settings.browserEntry() != null) settings.browserEntry().validate(true, config.sessions.explicitHttp());
        settings.apply(config);
        config.ratisSettingsRevision = release.revision();
    }

    private AccessControl.Principal authorize(String node, AccessControl.Principal actor, boolean administratorOnly) {
        var actual = tasks.currentPrincipal(actor);
        if (!actual.managesNodeRuntime(node) || administratorOnly && !actual.administers())
            throw new SecurityException("FORBIDDEN");
        if (node == null || !node.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}")) {
            throw new NoSuchElementException("NOT_FOUND");
        }
        lease.get();
        return actual;
    }

    private static ControlCipher cipher(PlatformConfig config) {
        return new ControlCipher(config.cluster.ratis.commandKey, config.cluster.id, "ratis-node-settings");
    }
    private static String releaseKey(String node) { return "node-settings/release/" + AuditStore.hash(node); }
    private static String observationKey(String node) { return "node-settings/observation/" + AuditStore.hash(node); }
    private static <T> T get(Value value, Class<T> type) throws IOException {
        return value.revision() == 0 ? null : Model.JSON.readValue(value.value(), type);
    }
}
