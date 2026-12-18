package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.Model;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

import static io.github.rivomesh.platform.RatisControlStore.Change;
import static io.github.rivomesh.platform.RatisControlStore.Mutation;
import static io.github.rivomesh.platform.RatisControlStore.Status;

/** Publishes a content-bound deployment revision while the operator retains the deployment file. */
final class RatisDeploymentProfiles {
    private final ClusterConfig cluster;
    private final RatisNodeDirectory nodes;
    private final RatisControlStore state;
    private final RatisCommandAudit audit;
    private final ControlCipher cipher;

    record Release(String node, String directory, String digest, String baseline, String previous, String operation, String actor) {}

    RatisDeploymentProfiles(ClusterConfig config, RatisNodeDirectory nodes) {
        cluster = config;
        this.nodes = nodes;
        state = nodes.controlStore();
        audit = new RatisCommandAudit(state, config.id);
        cipher = new ControlCipher(config.ratis.commandKey, config.id, "ratis-deployment-profile");
    }

    Map<String,Object> status(ControlStore.Node node, String active) throws IOException {
        var model = new LinkedHashMap<String,Object>();
        model.put("activeDigest", active);
        var release = release(state.value(key(node.id)));
        if (release != null && node.ownerDirectoryId.equals(release.directory())) {
            model.put("publishedDigest", release.digest());
            model.put("operation", release.operation());
            model.put("phase", release.digest().equals(active) ? "APPLIED" : "PUBLISHED");
        }
        return model;
    }

    Map<String,Object> review(ControlStore.Node target, String active, JsonNode input, String requestId,
                              AccessControl.Principal actor, ControlStore.Lease lease) throws IOException {
        String yaml = input.path("yaml").textValue(), baseline = input.path("expectedDigest").textValue();
        String published = input.path("expectedPublishedDigest").textValue();
        if (input.size() != 3 || yaml == null || yaml.isBlank() || yaml.getBytes(StandardCharsets.UTF_8).length > 384 * 1024
                || baseline == null || !baseline.matches("[A-Za-z0-9_-]{43}") || active == null
                || published == null || !published.isEmpty() && !published.matches("[A-Za-z0-9_-]{43}")
                || requestId != null && !requestId.matches("[A-Za-z0-9_-]{8,128}")) {
            throw new IllegalArgumentException("RATIS_SETTINGS_DEPLOYMENT_INVALID");
        }
        var draft = draft(yaml, target.id);
        String digest = cipher.signature(Model.JSON.writeValueAsString(draft));
        boolean unchanged = digest.equals(active);
        var inspection = Map.<String,Object>of("phase", "VALIDATED", "digest", digest, "matchesActive", unchanged,
                "loadsSecretsAtStartup", true);
        String key = key(target.id);
        if (requestId == null) {
            verifyBaseline(target, active, baseline, published, release(state.value(key)));
            return inspection;
        }
        String receiptKey = "deployment/operation/" + AuditStore.hash(target.id + "\n" + requestId);
        var requested = new Release(target.id, target.ownerDirectoryId, digest, baseline, published, requestId, actor.id);
        for (int attempt = 0; attempt < 8; attempt++) {
            var record = state.value(receiptKey);
            var retained = release(record);
            if (retained != null) {
                if (!requested.equals(retained)) throw new TaskService.Conflict("RATIS_SETTINGS_REQUEST_REUSED");
                return Map.of("phase", unchanged ? "APPLIED" : "PUBLISHED", "digest", digest, "operation", requestId);
            }
            var before = state.value(key);
            verifyBaseline(target, active, baseline, published, release(before));
            if (unchanged) throw new TaskService.Conflict("RATIS_SETTINGS_UNCHANGED");
            String serialized = Model.JSON.writeValueAsString(requested);
            var changes = new ArrayList<Change>();
            changes.add(new Change(key, before.revision(), serialized));
            changes.add(new Change(receiptKey, 0, serialized));
            var signer = nodes.registrationGuard(lease);
            var member = nodes.settingCapacityGuard(target, 200);
            changes.add(signer.key().equals(member.key()) ? member : signer);
            if (!signer.key().equals(member.key())) changes.add(member);
            var event = new AuditStore.Event();
            event.kind = "COMMAND";
            event.correlation = digest;
            event.clientRequestHash = AuditStore.hash(requestId);
            event.actorId = actor.id;
            event.actorRole = actor.role.name();
            event.subjectId = target.id;
            event.action = "RATIS_DEPLOYMENT_PROFILE";
            event.status = "PUBLISHED";
            event.code = "RATIS_SETTINGS_DEPLOYMENT_PUBLISHED";
            changes.addAll(audit.append(event));
            if (state.mutate(new Mutation(UUID.randomUUID(), changes)).status() == Status.APPLIED) {
                return Map.of("phase", "PUBLISHED", "digest", digest, "operation", requestId);
            }
        }
        throw new ControlStore.Unavailable();
    }

    private static void verifyBaseline(ControlStore.Node target, String active, String expected, String published,
                                       Release prior) {
        String latest = prior != null && target.ownerDirectoryId.equals(prior.directory()) ? prior.digest() : "";
        if (!active.equals(expected) || !published.equals(latest)) {
            throw new TaskService.Conflict("RATIS_SETTINGS_DEPLOYMENT_CHANGED");
        }
    }

    private PlatformConfig draft(String yaml, String nodeId) {
        try {
            var draft = PlatformConfig.readDraft(yaml.getBytes(StandardCharsets.UTF_8));
            if (draft == null || draft.cluster == null || draft.cluster.ratis == null || draft.cluster.ratis.commandKey == null
                    || !cluster.id.equals(draft.cluster.id) || draft.cluster.nodeId == null
                    || !nodeId.equals(draft.cluster.nodeId) && !environmentReference(draft.cluster.nodeId)
                    || draft.cluster.ratis.dynamicVoters != cluster.ratis.dynamicVoters
                    || draft.cluster.ratis.managedAccess != cluster.ratis.managedAccess
                    || draft.cluster.ratis.bootstrapTenant != cluster.ratis.bootstrapTenant
                    || draft.cluster.ratis.fixedMessageRoutes != cluster.ratis.fixedMessageRoutes
                    || draft.cluster.sharedTasks || draft.cluster.sharedAccess || draft.cluster.separateExecution
                    || draft.cluster.leaseMillis != cluster.leaseMillis || draft.cluster.maximumNodes != cluster.maximumNodes
                    || (draft.cluster.ratis.tls == null) != (cluster.ratis.tls == null)
                    || !cluster.ratis.dynamicVoters
                       && (!java.util.Objects.equals(draft.cluster.ratis.peers, cluster.ratis.peers)
                           || !java.util.Objects.equals(draft.cluster.ratis.peerAddresses, cluster.ratis.peerAddresses))
                    || !environmentReference(draft.cluster.ratis.commandKey)
                    && !java.security.MessageDigest.isEqual(draft.cluster.ratis.commandKey.getBytes(StandardCharsets.US_ASCII),
                    cluster.ratis.commandKey.getBytes(StandardCharsets.US_ASCII))) {
                throw new IllegalArgumentException("RATIS_SETTINGS_DEPLOYMENT_AUTHORITY_CHANGED");
            }
            NodeRuntimeSettings.read(draft).validate("RATIS_SETTINGS_INVALID");
            boolean regularPaths = draft.dataDirectory != null && draft.tasksDirectory != null
                    && !Path.of(draft.dataDirectory).normalize().equals(Path.of(draft.tasksDirectory).normalize());
            if (!regularPaths || draft.sessions == null || draft.bind == null || draft.bind.isBlank()
                    || draft.port < 0 || draft.port > 65535) {
                throw new IllegalArgumentException("RATIS_SETTINGS_DEPLOYMENT_INVALID");
            }
            draft.sessions.validate();
            WorkerSecretReferences.validate(draft.workerSecretReferences, draft.protectedEnvironment);
            if (draft.cluster.ratis.tls != null) {
                var tls = draft.cluster.ratis.tls;
                for (String asset : new String[]{tls.certificate, tls.privateKey, tls.caCertificate}) {
                    if (asset == null || asset.isBlank()) throw new IllegalArgumentException("RATIS_SETTINGS_CERTIFICATE_INVALID");
                    Path.of(asset);
                }
            }
            return draft;
        } catch (IOException | InvalidPathException invalid) {
            throw new IllegalArgumentException("RATIS_SETTINGS_DEPLOYMENT_INVALID");
        }
    }

    private static String key(String node) { return "deployment/profile/" + AuditStore.hash(node); }
    private static boolean environmentReference(String value) { return value.matches("\\$\\{[A-Za-z_][A-Za-z0-9_]*}"); }
    private static Release release(RatisControlStore.Value value) throws IOException {
        return value.revision() == 0 ? null : Model.JSON.readValue(value.value(), Release.class);
    }
}
