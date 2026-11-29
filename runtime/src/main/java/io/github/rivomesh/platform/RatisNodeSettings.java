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
    private static final List<String> INTEGER_FIELDS = List.of(
            "maxTasks", "maxRunningTasks", "workerHeapMiB", "controlThreads",
            "validationRetentionMinimumDays", "auditMaxEvents");
    private final PlatformConfig config;
    private final TaskService tasks;
    private final RatisNodeDirectory nodes;
    private final RatisControlStore state;
    private final Supplier<ControlStore.Lease> lease;
    private final RatisCommandAudit audit;
    private final RatisDeploymentProfiles profiles;
    private String reportedIncarnation;

    record Settings(int maxTasks, int maxRunningTasks, int workerHeapMiB, int controlThreads, long pollMillis,
                    int validationRetentionMinimumDays, int auditMaxEvents,
                    boolean autoStart, boolean validationArchiveReclaim) {
        static Settings read(PlatformConfig config) {
            return new Settings(config.maxTasks, config.maxRunningTasks, config.workerHeapMiB, config.controlThreads,
                    config.pollMillis, config.validationRetentionMinimumDays, config.auditMaxEvents,
                    config.autoStart, config.validationArchiveReclaim);
        }

        static Settings parse(JsonNode input) throws IOException {
            if (input == null || !input.isObject() || input.size() != INTEGER_FIELDS.size() + 3
                    || !input.path("pollMillis").isIntegralNumber() || !input.path("pollMillis").canConvertToLong()
                    || !input.path("autoStart").isBoolean() || !input.path("validationArchiveReclaim").isBoolean()) {
                throw new IllegalArgumentException("RATIS_SETTINGS_INVALID");
            }
            for (String field : INTEGER_FIELDS) {
                if (!input.path(field).isIntegralNumber() || !input.path(field).canConvertToInt()) {
                    throw new IllegalArgumentException("RATIS_SETTINGS_INVALID");
                }
            }
            var settings = Model.JSON.treeToValue(input, Settings.class);
            settings.validate();
            return settings;
        }

        void validate() {
            if (maxTasks < 1 || maxTasks > 200 || maxRunningTasks < 1 || maxRunningTasks > maxTasks
                    || workerHeapMiB < 64 || workerHeapMiB > 65536 || controlThreads < 1 || controlThreads > 32
                    || pollMillis < 100 || validationRetentionMinimumDays < 0
                    || auditMaxEvents < 1000 || auditMaxEvents > 10000000
                    || validationRetentionMinimumDays > io.github.rivomesh.validation.ValidationRetention.MAXIMUM_DAYS) {
                throw new IllegalArgumentException("RATIS_SETTINGS_INVALID");
            }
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
        }
    }

    record Release(String node, String directory, String revision, String baseRevision, String operation,
                   String actor, Settings settings) {}
    record Observation(String incarnation, String staged, String applied, Settings effective, String problem,
                       RatisDeploymentCredentials.PublicIdentity credentials, boolean validationArchiveConfigured,
                       String deploymentDigest) {}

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
        authorize(nodeId, actor);
        var revision = get(state.value(releaseKey(nodeId)), Release.class);
        var observation = get(state.value(observationKey(nodeId)), Observation.class);
        var member = nodes.liveRecoveryNode(nodeId);
        var result = new LinkedHashMap<String,Object>();
        result.put("revision", revision == null ? "" : revision.revision());
        result.put("active", observation != null && member.incarnation.equals(observation.incarnation()));
        if (observation != null && member.incarnation.equals(observation.incarnation())) {
            result.put("effective", observation.effective());
            if (observation.credentials() != null) result.put("credentials", observation.credentials());
            result.put("validationArchiveConfigured", observation.validationArchiveConfigured());
            if (observation.deploymentDigest() != null) {
                result.put("deployment", profiles.status(member, observation.deploymentDigest()));
            }
            if (observation.problem() != null) result.put("problem", observation.problem());
        }
        if (revision != null && member.ownerDirectoryId.equals(revision.directory())) {
            result.put("published", revision.settings());
            result.put("operation", revision.operation());
            result.put("phase", observation == null || !member.incarnation.equals(observation.incarnation()) ? "PUBLISHED"
                    : revision.revision().equals(observation.applied()) ? "APPLIED"
                    : revision.revision().equals(observation.staged()) ? "RESTART_REQUIRED" : "PUBLISHED");
        }
        return result;
    }

    Map<String,Object> reviewDeployment(String nodeId, JsonNode input, String requestId,
                                        AccessControl.Principal actor) throws IOException {
        authorize(nodeId, actor);
        var member = nodes.liveRecoveryNode(nodeId);
        var observation = get(state.value(observationKey(nodeId)), Observation.class);
        if (observation == null || !member.incarnation.equals(observation.incarnation()) || observation.deploymentDigest() == null) {
            throw new TaskService.Conflict("RATIS_SETTINGS_OBSERVATION_REQUIRED");
        }
        return profiles.review(member, observation.deploymentDigest(), input, requestId, actor, lease.get());
    }

    Map<String,Object> reviewCredentials(String nodeId, JsonNode input, AccessControl.Principal actor) throws IOException {
        authorize(nodeId, actor);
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
        authorize(nodeId, actor);
        var settings = Settings.parse(input.get("settings"));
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
                            || !earlier.settings().equals(settings) || !earlier.actor().equals(actor.id)) {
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
            if (settings.validationArchiveReclaim() && !observed.validationArchiveConfigured()) {
                throw new TaskService.Conflict("RATIS_SETTINGS_VALIDATION_ARCHIVE_REQUIRED");
            }
            var destination = nodes.settingCapacityGuard(member, settings.maxTasks());
            if (settings.equals(previous == null ? observed.effective() : previous.settings())) {
                throw new TaskService.Conflict("RATIS_SETTINGS_UNCHANGED");
            }
            if (!publish) return Map.of("phase", "VALIDATED", "revision", latest, "settings", settings,
                    "requiresRestart", true);
            authorize(nodeId, actor);
            var release = new Release(nodeId, member.ownerDirectoryId, UUID.randomUUID().toString(), latest,
                    requestId, actor.id, settings);
            String payload = Model.JSON.writeValueAsString(release);
            var changes = new ArrayList<Change>();
            changes.add(new Change(key, version.revision(), payload));
            changes.add(new Change(receipt, 0, payload));
            var issuer = nodes.registrationGuard(lease.get());
            changes.add(issuer.key().equals(destination.key()) ? destination : issuer);
            if (!issuer.key().equals(destination.key())) changes.add(destination);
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

    void stage() throws IOException {
        var current = lease.get();
        String node = current.nodeId;
        String directory = tasks.ownerDirectoryIdentity();
        String applied = config.ratisSettingsRevision;
        var published = get(state.value(releaseKey(node)), Release.class);
        if (published == null && current.incarnation.equals(reportedIncarnation)) return;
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
        var observed = new Observation(current.incarnation, staged, applied, Settings.read(config), problem,
                config.cluster.ratis.runtimeCredentials.identity(), config.validationArchiveDirectory != null, config.deploymentDigest);
        String key = observationKey(node);
        var before = state.value(key);
        if (observed.equals(get(before, Observation.class))) return;
        var result = state.mutate(new Mutation(UUID.randomUUID(), List.of(nodes.registrationGuard(current),
                new Change(key, before.revision(), Model.JSON.writeValueAsString(observed)))));
        if (result.status() == Status.APPLIED) reportedIncarnation = current.incarnation;
    }

    static void load(PlatformConfig config) throws IOException {
        Path volume = Path.of(config.dataDirectory), file = volume.resolve(FILE);
        if (!Files.exists(file, LinkOption.NOFOLLOW_LINKS)) return;
        if (config.cluster == null || config.cluster.ratis == null || config.cluster.ratis.commandKey == null
                || Files.isSymbolicLink(file) || !Files.isRegularFile(file)) {
            throw new IOException("RATIS_SETTINGS_STATE_INVALID");
        }
        var idFile = volume.resolve("owner-directory-id");
        if (!Files.isRegularFile(idFile, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("RATIS_SETTINGS_STATE_INVALID");
        }
        String directory = new String(PrivateFiles.read(idFile, 100), StandardCharsets.US_ASCII).trim();
        String sealed = new String(PrivateFiles.read(file, 16 * 1024), StandardCharsets.US_ASCII);
        var release = Model.JSON.readValue(cipher(config).open(directory, sealed), Release.class);
        if (!directory.equals(release.directory()) || !config.cluster.nodeId.equals(release.node())) {
            throw new IOException("RATIS_SETTINGS_STATE_INVALID");
        }
        release.settings().validate();
        release.settings().apply(config);
        config.ratisSettingsRevision = release.revision();
    }

    private void authorize(String node, AccessControl.Principal actor) {
        var actual = tasks.currentPrincipal(actor);
        if (!actual.administers() || !actual.node(node)) throw new SecurityException("FORBIDDEN");
        if (node == null || !node.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}")) {
            throw new NoSuchElementException("NOT_FOUND");
        }
        lease.get();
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
