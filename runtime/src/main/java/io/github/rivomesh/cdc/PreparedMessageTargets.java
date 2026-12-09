package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.PreparedMessageTarget;

import java.nio.file.Paths;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.Set;
import java.util.TreeSet;

/** V1 host binding for an offline addition to a prepared destination. */
public final class PreparedMessageTargets {
    private static final Map<String, BrokerMessageBindings.PreparedTarget> PROFILES = BrokerMessageBindings.preparedTargets();

    private PreparedMessageTargets() {}

    public record OwnerAuthority(Path brokerTools,String directoryBinding) {}

    public static boolean controllerVariable(String variable) {
        return PROFILES.values().stream().anyMatch(profile -> profile.toolsVariable().equals(variable)
                || profile.auditUser().equals(variable) || profile.auditPassword().equals(variable)
                || profile.trustedVariables().contains(variable));
    }

    public static boolean supported(PipelineConfig.Target target) {
        return PROFILES.containsKey(target.productId());
    }

    public static long reviewWindowMillis(JsonNode target) {
        var profile = PROFILES.get(target.path("product").asText());
        return profile != null && target.path("messaging").hasNonNull(profile.fields().ownerField())
                ? profile.reviewWindowMillis() : 0;
    }

    public static String ownerNode(PipelineConfig.Target target) {
        var profile = PROFILES.get(target.productId());
        return profile == null ? null : BrokerMessageBindings.preparedOption(target, profile.fields().ownerField());
    }

    static String ownerRequired(PipelineConfig.Target target) {
        return PROFILES.get(target.productId()).ownerRequired();
    }

    public static boolean publicError(String code) {
        return PROFILES.values().stream().map(BrokerMessageBindings.PreparedTarget::errorPrefix)
                .filter(java.util.Objects::nonNull).anyMatch(prefix -> code.startsWith(prefix)
                        && code.substring(prefix.length()).matches("[A-Z0-9_]+"));
    }

    public static String wrongOwner(PipelineConfig.Target target) {
        return PROFILES.get(target.productId()).wrongOwner();
    }

    public static boolean retryable(PipelineConfig.Target target, String code) {
        return supported(target) && PROFILES.get(target.productId()).retryableErrors().contains(code);
    }

    static String action(String code) {
        return PROFILES.values().stream().map(profile -> profile.actions().get(code))
                .filter(java.util.Objects::nonNull).findFirst().orElse(null);
    }

    static BrokerMessageBindings.PreparedReview originReview(PipelineConfig.Target target) {
        return PROFILES.get(target.productId()).originReview();
    }

    static String operatorRequired(PipelineConfig.Target target) {
        var profile = PROFILES.get(target.productId());
        // A V1 prepared append command can be pointed at an ordinary destination.
        return (profile == null ? PROFILES.values().iterator().next() : profile).originReview().operatorRequiredCode();
    }

    public static boolean prepared(PipelineConfig.Target target) {
        var profile = PROFILES.get(target.productId());
        return profile != null && BrokerMessageBindings.configuredMessageField(target, profile.fields().originField());
    }

    public static void validateDestination(PipelineConfig.Target target) {
        if (supported(target)) admission(target).validateDestination(BrokerMessageBindings.targetSettings(target));
    }

    public static void validateConfiguration(PipelineConfig.Target target) {
        if (supported(target)) {
            admission(target).validate(configuration(target));
            return;
        }
        // Reject fields from the legacy wire format before a different product can attempt execution.
        for (var profile : PROFILES.values()) {
            for (var option : profile.fields().misplacedFields()) {
                if (BrokerMessageBindings.configuredMessageField(target, option.field()))
                    throw new IllegalArgumentException(option.code());
            }
        }
    }

    /** The executor gets its native tool authority from the trusted controller service environment. */
    public static OwnerAuthority ownerAuthority(PipelineConfig.Target target, String node, String directory) {
        var profile = PROFILES.get(target.productId());
        String owner = ownerNode(target);
        if (owner == null || !owner.equals(node)
                || directory == null || directory.isBlank()) throw new IllegalStateException(profile.wrongOwner());
        String configured = System.getenv(profile.toolsVariable());
        if (configured == null || configured.isBlank()) throw new IllegalStateException(profile.missingTools());
        Path tools = Path.of(configured);
        if (!tools.isAbsolute() || !tools.equals(tools.normalize())) throw new IllegalStateException(profile.missingTools());
        return new OwnerAuthority(tools, Codec.sha256(node + "\n" + directory));
    }

    public static String ownerReservation(PipelineConfig.Target target) {
        return supported(target) ? admission(target).ownerReservation(configuration(target)) : null;
    }

    public static boolean reviewCommand(String command) {
        return PROFILES.values().stream().anyMatch(profile -> profile.reviewCommand().equals(command));
    }

    public static String appendUsage(String command) {
        return PROFILES.values().stream().filter(profile -> profile.appendCommand().equals(command))
                .map(BrokerMessageBindings.PreparedTarget::appendUsage).findFirst().orElse(null);
    }

    public static Object reviewCommand(String[] args) throws Exception {
        var entry = PROFILES.entrySet().stream().filter(candidate -> candidate.getValue().reviewCommand().equals(args[0]))
                .findFirst().orElseThrow();
        var profile = entry.getValue();
        boolean describe = args.length == 6 && "--describe".equals(args[5]);
        if (args.length != 5 && !describe) throw new IllegalArgumentException(profile.reviewUsage());
        var config = PipelineConfig.load(Paths.get(args[1]));
        if (describe) return provider(entry.getKey()).expectedOrigin(config.pipelineId, args[2], args[3], args[4]);
        var target = config.targets.stream().filter(item -> item.id.equals(args[2])).findFirst().orElse(null);
        if (target == null)
            return new PreparedMessageTarget.Review("BLOCKED", profile.missingTarget(), profile.writeGate(),
                    args[2], null, null, null, profile.reviewAction());
        var prepared = provider(entry.getKey());
        if (!entry.getKey().equals(target.productId())) {
            var origin = prepared.expectedOrigin(config.pipelineId, args[2], args[3], args[4]);
            return new PreparedMessageTarget.Review("BLOCKED", profile.wrongProfile(), profile.writeGate(),
                    args[2], origin.virtualHost(), origin.stream(), null, profile.reviewAction());
        }
        return prepared.reviewOrigin(BrokerMessageBindings.targetSettings(target),
                target.effectiveSyncMode() == PipelineConfig.SyncMode.INCREMENTAL_ONLY,
                config.pipelineId, target.id, args[3], args[4],
                System.getenv(profile.auditUser()), System.getenv(profile.auditPassword()));
    }

    public static void appendFingerprint(List<PipelineConfig.Target> targets, Map<String, Object> identity) {
        for (var profile : PROFILES.values()) {
            var fields = profile.fields();
            appendIdentity(targets, identity, fields.originIdentity(), fields.originField());
            appendIdentity(targets, identity, fields.ownerIdentity(), fields.ownerField());
        }
    }

    private static void appendIdentity(List<PipelineConfig.Target> targets, Map<String, Object> identity,
                                       String key, String field) {
        var values = new TreeMap<String, String>();
        for (var target : targets) {
            String value = BrokerMessageBindings.preparedOption(target, field);
            if (value != null) values.put(target.id, value);
        }
        if (!values.isEmpty()) identity.put(key, values);
    }

    static String initialProgress(PipelineConfig config, PipelineConfig.Target target, String generation) {
        var fields = PROFILES.get(target.productId()).fields();
        var origin = provider(target.productId()).expectedOrigin(config.pipelineId, target.id, generation,
                BrokerMessageBindings.preparedOption(target, fields.originField()));
        return admission(target).initialProgress(origin);
    }

    static String changedJournal(PipelineConfig.Target target) {
        return PROFILES.get(target.productId()).changedJournal();
    }

    private static PreparedMessageTarget.Configuration configuration(PipelineConfig.Target target) {
        return new PreparedMessageTarget.Configuration(BrokerMessageBindings.targetSettings(target),
                target.effectiveSyncMode() == PipelineConfig.SyncMode.INCREMENTAL_ONLY, ownerNode(target));
    }

    private static PreparedMessageTarget.Admission admission(PipelineConfig.Target target) {
        var admission = provider(target.productId()).preparedAdmission();
        if (admission == null) throw new IllegalArgumentException("MESSAGE_PREPARED_DESTINATION_UNAVAILABLE");
        return admission;
    }

    static PreparedMessageTarget.WriteExclusion open(Path tools,PipelineConfig config,PipelineConfig.Target target,
                                                       String generation,List<TableSchema> tables)throws Exception {
        return open(tools,config,target,generation,tables,Long.MAX_VALUE);
    }

    static PreparedMessageTarget.WriteExclusion open(Path tools,PipelineConfig config,PipelineConfig.Target target,
                                                       String generation,List<TableSchema> tables,long deadline)throws Exception {
        var channels = new TreeSet<String>();
        for (var table : tables) {
            if (!target.includes(table)) continue;
            String namespace = target.mappings.get(table.database);
            channels.add(namespace + ".__schema");
            channels.add(namespace + ".__transactions");
            channels.add(MessageSink.channel(namespace, table));
        }
        return provider(target.productId()).acquireExclusion(BrokerMessageBindings.targetSettings(target),
                config.pipelineId,generation,channels,tools,deadline);
    }

    static void validateProgress(PipelineConfig.Target target,String progress) {
        provider(target.productId()).validatePreparedProgress(progress);
    }

    private static PreparedMessageTarget provider(String product) {
        if (MessageConnectors.require(product).provider() instanceof PreparedMessageTarget prepared) return prepared;
        throw new IllegalArgumentException("MESSAGE_PREPARED_DESTINATION_UNAVAILABLE");
    }
}
