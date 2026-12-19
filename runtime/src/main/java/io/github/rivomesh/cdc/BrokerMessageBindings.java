package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.Config;
import io.github.rivomesh.Model;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.api.ConnectorProvider;
import io.github.rivomesh.api.FixedMessageDestination;
import io.github.rivomesh.api.MessageSourceProvider;

import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/** Maps original broker task fields to the same settings used by discovered message providers. */
public final class BrokerMessageBindings {
    record Source(String group, String namespace, String invalidCode, String optionsMismatchCode,
                  String targetScopeCode, boolean managedTargetOnly, String probeCapability,
                  Map<String, String> fields, String endpointField, String fallbacksField,
                  List<String> additionalTargets, boolean boundedCapture, boolean structuredConnection,
                  Map<String, IdentityField> identity, Set<String> connectionFields,
                  Map<String, ConnectionDefault> connectionDefaults, boolean verifyDraftResource, String diagnosticAddressScheme) {
        Source {
            additionalTargets = additionalTargets == null ? List.of() : List.copyOf(additionalTargets);
            endpointField = endpointField == null ? "url" : endpointField;
            identity = identity == null ? Map.of() : Map.copyOf(identity);
        }
    }

    record Binding(String product, Source source, Map<String, String> targetFields, boolean canonicalTargetAddress,
                   boolean uniqueTarget, boolean structuredTargetConnection, boolean nativeRelay,
                   Map<String, IdentityField> targetIdentity, TargetAdmission targetAdmission, TargetEndpoint targetEndpoint,
                   BoundedTarget boundedTarget, RelayTarget relayTarget, TargetResource targetResource,
                   boolean validateTargetProfile, List<String> connectionSchemes, String connectionSourceProduct,
                   String connectionTargetProduct, TargetConnection targetConnection, TargetOperations targetOperations,
                   SavedRoleFields savedRoleFields, WorkerEnvironment workerEnvironment, CatalogBrowse catalogBrowse,
                   SavedAdmission savedAdmission, Map<String, ReservedOption> reservedOptions, Map<String, String> probeCodes,
                   SavedProjection savedProjection, SavedOptions savedOptions, SavedProviderOption savedProviderOption,
                   Set<String> publicConfigurationCodes, Map<String, String> unboundedTargetOptions,
                   Map<String, IdentityField> commonTargetIdentity) {}

    public record CatalogBrowse(String capability, String scheme, String resourcePattern, Set<String> excludedNames,
                                int maxResources, String anonymousDestinationOnlyCode) {
        public boolean validName(String name) {
            return name != null && !excludedNames.contains(name) && name.matches(resourcePattern);
        }
    }

    public static CatalogBrowse catalogBrowse(String product) {
        var binding = BINDINGS.get(product);
        return binding == null ? null : binding.catalogBrowse();
    }

    public enum SavedValidation { SECURITY_PROFILE, PROVIDER, PARSE_SETTINGS }
    public enum CredentialGuard { ALWAYS, WHEN_CONFIGURED }

    public record SavedAdmission(SavedValidation source, SavedValidation sink, CredentialGuard credentialGuard,
                                 String implicitRole, boolean probeSinkAsSource, String missingProfileCode) {}

    public record SavedOptions(String group, String invalidCode, String nonObjectCode, boolean nullable,
                               boolean merge, Integer exactFieldCount, String present, String optionalCountField,
                               Map<String, SavedOptionField> fields) {}

    public record SavedOptionField(int limit, int maxEntries, boolean emptyByDefault, boolean required,
                                   boolean showNull, String defaultValue, boolean credentialIndependent) {}

    public record SavedProviderOption(String field, String invalidCode) {}

    public static SavedOptions savedOptions(String product) {
        var binding = BINDINGS.get(product);
        return binding == null ? null : binding.savedOptions();
    }

    public static SavedProviderOption savedProviderOption(String product) {
        var binding = BINDINGS.get(product);
        return binding == null ? null : binding.savedProviderOption();
    }

    public static Set<String> savedOptionGroups() {
        return SAVED_OPTION_GROUPS;
    }

    public static Set<String> savedProviderOptionFields() {
        return SAVED_PROVIDER_OPTION_FIELDS;
    }

    public record SavedProjection(BootstrapFields bootstrap, EndpointFields endpointParts) {}

    public record BootstrapFields(String destinationField, String additionalField, Map<String, String> defaults,
                                  String protocolOption, String credentialProtocolPrefix, String invalidProfileCode,
                                  String missingSinkCode, String missingSinkMessage) {}

    public record EndpointFields(String hostField, String portField, String pathField, String tlsField, String fallbacksField) {}

    public static SavedProjection savedProjection(String product) {
        var binding = BINDINGS.get(product);
        return binding == null ? null : binding.savedProjection();
    }

    public static String savedEndpointField(String product) {
        return BINDINGS.get(product).source().endpointField();
    }

    record ReservedOption(int order, String code) {}

    public static boolean known(String product) {
        return product != null && (BINDINGS.containsKey(product) || MessageConnectorV1.known(product));
    }

    public static SavedAdmission savedAdmission(String product) {
        var binding = BINDINGS.get(product);
        return binding == null ? null : binding.savedAdmission();
    }

    record SavedRoleFields(Set<String> source, Set<String> sink) {}

    public record WorkerEnvironment(String variable, String sourceGroup, String sourceFlag, String targetEndpointPrefix) {}

    private static Map<String, WorkerEnvironment> workerEnvironments() {
        var profiles = new TreeMap<String, WorkerEnvironment>();
        BINDINGS.forEach((product, binding) -> {
            if (binding.workerEnvironment() != null) profiles.put(product, binding.workerEnvironment());
        });
        return Map.copyOf(profiles);
    }

    public static Map<String, WorkerEnvironment> workerEnvironmentProfiles() {
        return WORKER_ENVIRONMENTS;
    }

    record TargetOperations(NamespaceClaim namespaceClaim, boolean singleLog, boolean providerClaims,
                            RetainedReceipt retainedReceipt, GapRoute gapRoute, OfflineAppend offlineAppend,
                            boolean implicitSink, PreparedTarget preparedTarget,
                            PhysicalTopic physicalTopic) {}

    public record FixedTopicCodes(String observed, String replaced, String unavailable, String occupied,
                                  String clusterRequired, String invalidPreview, String appendRequiresActiveTask) {}

    public record PhysicalTopic(String topicClaimPrefix, String reservationNamespace, String workerGrantVariable, String identityField, String appendFlag,
                                String previewKey, String sourceProduct, String securityProtocol,
                                String excludedRouteMechanism, Set<String> previewMechanisms, FixedTopicCodes codes,
                                Map<String, String> readinessActions, String defaultReadinessAction, String standaloneAction) {
        public String reservation(String cluster, String topic) {
            return reservationNamespace + "\n" + cluster + "\n" + topic;
        }

        public String action(String code) {
            return readinessActions.getOrDefault(code, defaultReadinessAction);
        }

        public boolean requested(JsonNode target) {
            return target.path("messaging").hasNonNull(identityField);
        }

        public boolean append(PipelineConfig.Target target) {
            var messaging = target.messaging;
            return messaging != null && field(messaging, identityField) != null
                    && Boolean.TRUE.equals(field(messaging, appendFlag))
                    && target.effectiveSyncMode() == PipelineConfig.SyncMode.INCREMENTAL_ONLY && !messaging.autoCreate
                    && messaging.recoveryNotice == null && !messaging.retainPublicationAttempts && !messaging.gapNotice;
        }

        public boolean allowsRoute(PipelineConfig.Messaging options) {
            return !options.autoCreate && securityProtocol.equals(options.securityProtocol)
                    && !excludedRouteMechanism.equals(options.saslMechanism);
        }

        public ObjectNode previewOptions(JsonNode target) {
            if (!(target.path("messaging") instanceof ObjectNode options)
                    || !PipelineConfig.SyncMode.INCREMENTAL_ONLY.name().equals(target.path("syncMode").asText())
                    || !options.path("autoCreate").isBoolean() || options.path("autoCreate").asBoolean()
                    || !securityProtocol.equals(options.path("securityProtocol").asText())
                    || !previewMechanisms.contains(options.path("saslMechanism").asText())
                    || options.hasNonNull("recoveryNotice") || options.path("retainPublicationAttempts").asBoolean()
                    || options.path("gapNotice").asBoolean()) return null;
            return options;
        }

        public void preparePreviewOptions(ObjectNode options) {
            if (!options.path(appendFlag).asBoolean()) {
                options.remove(identityField);
                options.put("autoCreate", true);
            }
        }

        public FixedMessageDestination.Observation inspect(PipelineConfig.Target target,
                PublicationOwnership.Topic expected, long deadline) throws InterruptedException {
            if (MessageConnectors.require(target.productId()).provider() instanceof FixedMessageDestination fixed)
                return fixed.inspectEmpty(targetSettings(target), expected.clusterSha256(), expected.topicId(), deadline);
            return new FixedMessageDestination.Observation(codes.unavailable(), null, null);
        }
    }

    public record PreparedTarget(String reviewCommand, String reviewUsage, String appendCommand, String appendUsage,
                                 String toolsVariable, String auditUser, String auditPassword, Set<String> trustedVariables,
                                 String missingTarget, String wrongProfile, String writeGate, String reviewAction,
                                 String wrongOwner, String ownerRequired, String missingTools, String changedJournal, String errorPrefix,
                                 Map<String, String> actions, Set<String> retryableErrors, PreparedFields fields, long reviewWindowMillis,
                                 PreparedReview originReview) {}

    public record PreparedReview(String operatorRequiredCode, String verifiedCode, String verifiedAction) {}

    record NamespaceClaim(String field, String prefix, String dedicatedFlag, String dedicatedPrefix,
                          String ratisDedicatedPrefix) {}

    record RetainedReceipt(String enabledField, String errorPrefix, String availableFlag, String fingerprintLiteral,
                           String ownerErrorPrefix, boolean forwardSyncFailures) {}

    public record PreparedFields(String originField, String ownerField, String originIdentity, String ownerIdentity,
                                 List<MisplacedOption> misplacedFields) {}

    public record MisplacedOption(String field, String code) {}

    enum GapRoute { DOT_BINDING, PROVIDER_MAPPING, TOPIC_NAMESPACE, GENERATED }

    record OfflineAppend(Map<String, JsonNode> required, boolean ownerApply, String dedicatedFlag,
                         String sharedIsolationCode, String sharedIsolationAction) {
        OfflineAppend { required = required == null ? Map.of() : Map.copyOf(required); }
    }

    public enum ConnectionDefault {
        FALSE, EMPTY;

        public boolean absent(JsonNode value) {
            return this == FALSE ? !value.asBoolean() : value.isEmpty();
        }

        public boolean equivalent(JsonNode left, JsonNode right) {
            return this == FALSE ? left.asBoolean() == right.asBoolean()
                    : left.equals(right) || left.isEmpty() && right.isEmpty();
        }
    }

    public record SourceConnection(String group, boolean structured, Set<String> fields,
                                   Map<String, ConnectionDefault> defaults) {
        public SourceConnection {
            fields = Set.copyOf(fields);
            defaults = defaults == null ? Map.of() : Map.copyOf(defaults);
        }
    }

    public record TargetConnection(Set<String> endpointFields, boolean tokenCredential,
                                   String roleGroup, Map<String, RoleField> fields) {
        public TargetConnection {
            endpointFields = endpointFields == null ? Set.of() : Set.copyOf(endpointFields);
            fields = Map.copyOf(fields);
        }
    }

    public record RoleField(String field, String listPrefix, boolean clearMissing, boolean omitEmpty) {}

    record IdentityField(String field, IdentityMode mode, String literal, Map<String, IdentityField> members) {
        IdentityField {
            mode = mode == null ? IdentityMode.ALWAYS : mode;
        }
    }

    enum IdentityMode {
        ALWAYS, WHEN_PRESENT, WHEN_TRUE, WHEN_NONEMPTY, WHEN_NONZERO, SORTED_SET, EMPTY_AS_NULL, CANONICAL_SOURCE_ADDRESS
    }

    record TargetAdmission(List<String> sources, boolean databaseProviders, String code) {}

    record TargetEndpoint(List<String> schemes, boolean allowPath, Map<String, Integer> defaultPorts) {}

    record TargetResource(String field, String prefixKey, String dedicatedFlag, String namespaceKey, String dedicatedKey,
                          String explicitField) {}

    record BoundedTarget(String code, ProviderValidation providerValidation, Integer maxMessageBytes,
                         List<String> defaultFields, Map<String, String> patterns) {
        BoundedTarget {
            patterns = patterns == null ? Map.of() : Map.copyOf(patterns);
        }
    }

    enum ProviderValidation { BEFORE, CONNECTION_FIRST }

    record RelayTarget(String code, List<String> defaultFields) {}

    private static final PipelineConfig.Messaging V1_DEFAULTS = new PipelineConfig.Messaging();
    private static final Map<String, Binding> BINDINGS = load();
    private static final Set<String> PUBLIC_CONFIGURATION_CODES = BINDINGS.values().stream()
            .map(Binding::publicConfigurationCodes).filter(Objects::nonNull).flatMap(Set::stream)
            .collect(java.util.stream.Collectors.toUnmodifiableSet());
    private static final Set<String> PHYSICAL_WORKER_VARIABLES = BINDINGS.values().stream()
            .map(Binding::targetOperations).filter(Objects::nonNull).map(TargetOperations::physicalTopic)
            .filter(Objects::nonNull).map(PhysicalTopic::workerGrantVariable).filter(Objects::nonNull)
            .collect(java.util.stream.Collectors.toUnmodifiableSet());
    private static final Set<String> SAVED_OPTION_GROUPS = BINDINGS.values().stream()
            .map(Binding::savedOptions).filter(Objects::nonNull).map(SavedOptions::group)
            .collect(java.util.stream.Collectors.toUnmodifiableSet());
    private static final Set<String> SAVED_PROVIDER_OPTION_FIELDS = BINDINGS.values().stream()
            .map(Binding::savedProviderOption).filter(Objects::nonNull).map(SavedProviderOption::field)
            .collect(java.util.stream.Collectors.toUnmodifiableSet());
    private static final List<Map.Entry<String, ReservedOption>> RESERVED_OPTIONS = BINDINGS.values().stream()
            .filter(binding -> binding.reservedOptions() != null).flatMap(binding -> binding.reservedOptions().entrySet().stream())
            .sorted(java.util.Comparator.comparingInt(option -> option.getValue().order())).toList();
    private static final Map<String, String> UNBOUNDED_TARGET_OPTIONS = BINDINGS.values().stream()
            .map(Binding::unboundedTargetOptions).filter(Objects::nonNull).flatMap(options -> options.entrySet().stream())
            .collect(java.util.stream.Collectors.toUnmodifiableMap(Map.Entry::getKey, Map.Entry::getValue));
    private static final Map<String, IdentityField> COMMON_TARGET_IDENTITY = BINDINGS.values().stream()
            .map(Binding::commonTargetIdentity).filter(Objects::nonNull).flatMap(fields -> fields.entrySet().stream())
            .collect(java.util.stream.Collectors.toUnmodifiableMap(Map.Entry::getKey, Map.Entry::getValue));
    private static final List<RetainedReceipt> RECEIPT_FINGERPRINTS = BINDINGS.values().stream()
            .map(Binding::targetOperations).filter(Objects::nonNull).map(TargetOperations::retainedReceipt)
            .filter(receipt -> receipt != null && receipt.fingerprintLiteral() != null).toList();
    private static final Map<String, WorkerEnvironment> WORKER_ENVIRONMENTS = workerEnvironments();
    private static final Map<String, Integer> DEFAULT_PORTS = defaultPorts();
    private static final Map<String, SourceConnection> SOURCE_CONNECTIONS = sourceConnections();

    private BrokerMessageBindings() {}

    public static boolean source(String product) {
        return product != null && BINDINGS.containsKey(product) && BINDINGS.get(product).source() != null;
    }

    public static boolean verifyDraftResource(String product) {
        var binding = BINDINGS.get(product);
        return binding != null && binding.source() != null && binding.source().verifyDraftResource();
    }

    public static Set<String> savedRoleFields(String product, boolean source) {
        var binding = BINDINGS.get(product);
        if (binding == null || binding.savedRoleFields() == null) return null;
        return source ? binding.savedRoleFields().source() : binding.savedRoleFields().sink();
    }

    public static boolean target(String product) {
        return product != null && BINDINGS.containsKey(product) && BINDINGS.get(product).targetFields() != null;
    }

    private static Map<String, SourceConnection> sourceConnections() {
        var profiles = new TreeMap<String, SourceConnection>();
        BINDINGS.forEach((product, binding) -> {
            var source = binding.source();
            if (source != null) profiles.put(product, new SourceConnection(source.group(), source.structuredConnection(),
                    source.connectionFields(), source.connectionDefaults()));
        });
        for (var product : MessageConnectorV1.providerCatalogProducts()) {
            var legacy = MessageConnectorV1.source(product);
            if (legacy != null) profiles.putIfAbsent(product, new SourceConnection(legacy.group(),
                    legacy.fallbackEndpoints(), Set.of("url", "endpoints"), null));
        }
        return Map.copyOf(profiles);
    }

    public static SourceConnection sourceConnection(String product) {
        return SOURCE_CONNECTIONS.get(product);
    }

    public static Collection<SourceConnection> sourceConnectionsForReferences() {
        return SOURCE_CONNECTIONS.values();
    }

    public static TargetConnection targetConnection(String product) {
        var binding = BINDINGS.get(product);
        return binding == null ? null : binding.targetConnection();
    }

    public static String connectionSourceProduct(String product) {
        var binding = BINDINGS.get(product);
        return binding == null || binding.connectionSourceProduct() == null ? product : binding.connectionSourceProduct();
    }

    public static String connectionTargetProduct(String product) {
        var binding = BINDINGS.get(product);
        return binding == null || binding.connectionTargetProduct() == null ? product : binding.connectionTargetProduct();
    }

    public static List<String> connectionSchemes(String product) {
        var binding = BINDINGS.get(product);
        if (binding == null) return List.of();
        if (binding.connectionSchemes() != null) return binding.connectionSchemes();
        var target = BINDINGS.get(connectionTargetProduct(product)).targetEndpoint();
        return target == null ? List.of() : target.schemes();
    }

    public static void bindStructuredSource(ObjectNode options, SourceConnection profile, Config.Source configured) {
        Object sourceSettings = MessageConnectorV1.sourceGroup(profile.group()) == null
                ? field(configured, profile.group()) : configured.messageSource(configured.type);
        for (String name : profile.fields()) {
            JsonNode value = Model.JSON.valueToTree(field(sourceSettings, name));
            var fallback = profile.defaults().get(name);
            if (value.isNull() || fallback != null && fallback.absent(value)) options.remove(name);
            else options.set(name, value);
        }
    }

    private static TargetOperations operations(String product) {
        var binding = BINDINGS.get(product);
        return binding == null ? null : binding.targetOperations();
    }

    private static boolean dedicated(PipelineConfig.Messaging settings, String flag) {
        return flag == null || Boolean.TRUE.equals(field(settings, flag));
    }

    public static String namespaceClaim(PipelineConfig.Target target, String pipeline) {
        String publication = namedPublicationClaim(target);
        if (publication != null) return publication;
        var operations = operations(target.productId());
        var legacy = MessageConnectorV1.destination(target.productId());
        var claim = operations == null ? null : operations.namespaceClaim();
        if (claim == null) {
            return legacy == null || legacy.streamClaimPrefix() == null ? null : legacy.streamClaimPrefix() + target.messaging.stream;
        }
        return claim.dedicatedPrefix() != null && dedicated(target.messaging, claim.dedicatedFlag())
                ? claim.dedicatedPrefix() + pipeline + ":" + target.id
                : claim.prefix() + field(target.messaging, claim.field());
    }

    public static String ratisNamespaceClaim(PipelineConfig.Target target, String pipeline) {
        var operations = operations(target.productId());
        var claim = operations == null ? null : operations.namespaceClaim();
        return claim != null && claim.ratisDedicatedPrefix() != null && dedicated(target.messaging, claim.dedicatedFlag())
                ? claim.ratisDedicatedPrefix() + "\n" + pipeline + "\n" + target.id : null;
    }

    public static boolean uniqueFixedTopic(PipelineConfig.Target target) {
        var operations = operations(target.productId());
        var claim = operations == null ? null : operations.namespaceClaim();
        return claim != null && claim.dedicatedFlag() != null && !dedicated(target.messaging, claim.dedicatedFlag());
    }

    public static boolean singleLog(String product) {
        var operations = operations(product);
        var legacy = MessageConnectorV1.destination(product);
        return operations != null && operations.singleLog() || legacy != null && legacy.singleLog();
    }

    public static boolean providerClaims(String product) {
        var operations = operations(product);
        return operations != null && operations.providerClaims();
    }

    public static boolean implicitSink(String product) {
        var operations = operations(product);
        var legacy = MessageConnectorV1.destination(product);
        return operations != null && operations.implicitSink() || legacy != null && legacy.implicitSink();
    }

    public static boolean physicalTopic(String product) {
        return physicalTopicProfile(product) != null;
    }

    public static PhysicalTopic physicalTopicProfile(String product) {
        var operations = operations(product);
        return operations == null ? null : operations.physicalTopic();
    }

    public static boolean isWorkerGrantVariable(String name) {
        return PHYSICAL_WORKER_VARIABLES.contains(name);
    }

    public static PhysicalTopic physicalTopicProfile(JsonNode target) {
        return physicalTopicProfile(target.path("product").asText());
    }

    public static String topicClaim(String product, String topic) {
        return physicalTopicProfile(product).topicClaimPrefix() + topic;
    }

    static String fixedAppendAction(String code) {
        for (var binding : BINDINGS.values()) {
            var profile = physicalTopicProfile(binding.product());
            if (profile != null && profile.codes().clusterRequired().equals(code)) return profile.standaloneAction();
        }
        return null;
    }

    public static PreparedTarget preparedTarget(String product) {
        var operations = operations(product);
        return operations == null ? null : operations.preparedTarget();
    }

    static Map<String, PreparedTarget> preparedTargets() {
        var profiles = new TreeMap<String, PreparedTarget>();
        for (String product : BINDINGS.keySet()) {
            var prepared = preparedTarget(product);
            if (prepared != null) profiles.put(product, prepared);
        }
        return Map.copyOf(profiles);
    }

    public static boolean retainedReceipt(PipelineConfig.Target target) {
        var operations = operations(target.productId());
        var receipt = operations == null ? null : operations.retainedReceipt();
        return receipt == null ? MessageConnectorV1.retainedReview(target.productId())
                : receipt.enabledField() == null || target.messaging != null && dedicated(target.messaging, receipt.enabledField());
    }

    public static void describeRetainedReceipt(PipelineConfig.Target target, Map<String, Object> row) {
        var operations = operations(target.productId());
        var receipt = operations == null ? null : operations.retainedReceipt();
        if (receipt != null && receipt.availableFlag() != null && retainedReceipt(target))
            row.put(receipt.availableFlag(), true);
    }

    static boolean configuredMessageField(PipelineConfig.Target target, String name) {
        return target.messaging != null && !Objects.equals(field(target.messaging, name), field(V1_DEFAULTS, name));
    }

    static String preparedOption(PipelineConfig.Target target, String name) {
        return target.messaging == null ? null : (String) field(target.messaging, name);
    }

    public static void validateUnboundedTarget(PipelineConfig.Target target) {
        UNBOUNDED_TARGET_OPTIONS.forEach((field, code) -> {
            if (configuredMessageField(target, field)) throw new IllegalArgumentException(code);
        });
    }

    public static boolean receiptReviewError(String code, boolean syncFailure) {
        if (code == null) return false;
        return BINDINGS.values().stream().map(Binding::targetOperations).filter(Objects::nonNull)
                .map(TargetOperations::retainedReceipt).filter(Objects::nonNull)
                .filter(receipt -> receipt.ownerErrorPrefix() != null && (!syncFailure || receipt.forwardSyncFailures()))
                .anyMatch(receipt -> code.startsWith(receipt.ownerErrorPrefix())
                        && code.substring(receipt.ownerErrorPrefix().length()).matches("[A-Z_]{3,100}"));
    }

    public static String connectionProbeCode(String product, String code) {
        var profile = BINDINGS.get(connectionTargetProduct(product));
        return profile == null || profile.probeCodes() == null ? null : profile.probeCodes().get(code);
    }

    static String receiptErrorPrefix(String product) {
        var operations = operations(product);
        var receipt = operations == null ? null : operations.retainedReceipt();
        return receipt == null || receipt.errorPrefix() == null ? product + "_RECOVERY_" : receipt.errorPrefix();
    }

    static GapRoute gapRoute(String product) {
        var operations = operations(product);
        return operations == null || operations.gapRoute() == null ? GapRoute.GENERATED : operations.gapRoute();
    }

    static boolean offlineAppend(PipelineConfig.Target target) {
        var operations = operations(target.productId());
        var append = operations == null ? null : operations.offlineAppend();
        return append == null ? MessageConnectorV1.offlineAppend(target.productId())
                : append.required().entrySet().stream().allMatch(rule ->
                        rule.getValue().equals(Model.JSON.valueToTree(field(target.messaging, rule.getKey()))));
    }

    static boolean ownerAppend(PipelineConfig.Target target) {
        var operations = operations(target.productId());
        var append = operations == null ? null : operations.offlineAppend();
        var legacy = MessageConnectorV1.destination(target.productId());
        return append != null && append.ownerApply() && dedicated(target.messaging, append.dedicatedFlag())
                || legacy != null && legacy.localAppend();
    }

    static OfflineAppend sharedAppendIsolation(PipelineConfig.Target target) {
        var operations = operations(target.productId());
        var append = operations == null ? null : operations.offlineAppend();
        return append != null && append.sharedIsolationCode() != null && !dedicated(target.messaging, append.dedicatedFlag()) ? append : null;
    }

    public static boolean publicConfigurationCode(String code) {
        return code != null && PUBLIC_CONFIGURATION_CODES.contains(code);
    }

    public static boolean targetTokenCredential(String product, String username) {
        var profile = targetConnection(product);
        return profile != null && profile.tokenCredential()
                || MessageConnectorV1.tokenWithoutUsername(product) && username.isEmpty();
    }

    public static int defaultTargetPort(String scheme, int fallback) {
        return DEFAULT_PORTS.getOrDefault(scheme, fallback);
    }

    private static Map<String, Integer> defaultPorts() {
        var ports = new TreeMap<String, Integer>();
        for (var binding : BINDINGS.values()) {
            var profile = binding.targetEndpoint();
            if (profile == null || profile.defaultPorts() == null) continue;
            profile.defaultPorts().forEach((scheme, port) -> {
                Integer prior = ports.putIfAbsent(scheme, port);
                if (prior != null && !prior.equals(port))
                    throw new IllegalStateException("BROKER_MESSAGE_BINDINGS_INVALID");
            });
        }
        return Map.copyOf(ports);
    }

    private static String explicitResource(PipelineConfig.Target target, TargetResource profile) {
        return profile == null || profile.explicitField() == null ? null
                : (String) field(target.messaging, profile.explicitField());
    }

    public static String namedPublicationClaim(PipelineConfig.Target target) {
        var binding = BINDINGS.get(target.productId());
        String resource = explicitResource(target, binding == null ? null : binding.targetResource());
        return resource == null ? null : target.productId() + ":publication:" + resource;
    }

    /** Describes the public consumer resource without exposing connection parameters. */
    public static void describeResource(PipelineConfig.Target target, String pipeline, String generation, Map<String, Object> row) {
        var binding = BINDINGS.get(target.productId());
        var profile = binding == null ? null : binding.targetResource();
        if (profile == null) {
            if (MessageConnectorV1.destination(target.productId()) != null) row.put("resource", target.messaging.stream);
            return;
        }
        String explicit = explicitResource(target, profile);
        if (explicit != null) {
            row.put("resource", explicit);
            return;
        }
        if (profile.field() == null) return;
        String configured = (String) field(target.messaging, profile.field());
        boolean dedicated = profile.dedicatedFlag() != null && Boolean.TRUE.equals(field(target.messaging, profile.dedicatedFlag()));
        if (dedicated) {
            row.put(profile.dedicatedKey(), true);
            row.put(profile.namespaceKey(), configured.substring(0, configured.lastIndexOf('/')));
        }
        if (profile.prefixKey() != null) row.put(profile.prefixKey(), configured);
        if (dedicated || profile.prefixKey() != null) {
            if (generation != null)
                row.put("resource", physicalDestination(target.productId(), configured,
                        MessagePublishers.binding(pipeline, target.id, generation)));
        } else {
            row.put("resource", configured);
        }
    }

    public static void validateTargetSource(String targetProduct, String sourceProduct, boolean databaseProvider) {
        var binding = BINDINGS.get(targetProduct);
        var admission = binding == null ? null : binding.targetAdmission();
        if (admission != null && !admission.sources().contains(sourceProduct)
                && !(admission.databaseProviders() && databaseProvider))
            throw new IllegalArgumentException(admission.code());
    }

    public static boolean validateBoundedTarget(PipelineConfig.Target target) {
        var binding = BINDINGS.get(target.productId());
        var bounded = binding == null ? null : binding.boundedTarget();
        if (bounded == null) return false;
        var provider = MessageConnectors.require(target.productId()).provider();
        var settings = target.messaging;
        if (bounded.providerValidation() == ProviderValidation.BEFORE)
            provider.validate(targetSettings(target));
        else
            provider.validateConnection(target.url, target.username, target.password);

        if (settings.autoCreate || settings.replicas != 1 || !settings.endpoints.isEmpty() || settings.token != null
                || target.effectiveSyncMode() != PipelineConfig.SyncMode.INCREMENTAL_ONLY
                || bounded.maxMessageBytes() != null && settings.maxMessageBytes > bounded.maxMessageBytes()
                || !hasDefaults(settings, bounded.defaultFields())
                || bounded.patterns().entrySet().stream().anyMatch(rule ->
                    !(field(settings, rule.getKey()) instanceof String value) || !value.matches(rule.getValue())))
            throw new IllegalArgumentException(bounded.code());

        if (bounded.providerValidation() == ProviderValidation.CONNECTION_FIRST)
            provider.validate(targetSettings(target));
        validateTargetProfile(target);
        return true;
    }

    public static void validateRelayTarget(String source, PipelineConfig.Target target) {
        if (!nativeRelay(source, target.productId())) return;
        var relay = BINDINGS.get(target.productId()).relayTarget();
        if (relay != null && (target.messaging == null || target.messaging.autoCreate
                || !hasDefaults(target.messaging, relay.defaultFields())))
            throw new IllegalArgumentException(relay.code());
    }

    private static boolean hasDefaults(PipelineConfig.Messaging settings, List<String> defaults) {
        return defaults.stream().allMatch(name -> Objects.equals(field(settings, name), field(V1_DEFAULTS, name)));
    }

    public static void validateTargetProfile(PipelineConfig.Target target) {
        String product = target.productId();
        var binding = BINDINGS.get(product);
        String scheme = io.github.rivomesh.api.BrokerCa.BROKER_TLS.get(product);
        String trust = target.messaging.tlsTrustCertsFilePath;
        if (scheme != null && trust != null && !trust.isEmpty()
                && (!trust.startsWith(io.github.rivomesh.api.BrokerCa.PREFIX)
                    || !io.github.rivomesh.api.BrokerCa.valid(trust)
                    || target.url == null || !target.url.startsWith(scheme)))
            throw new IllegalArgumentException("CONNECTION_MANAGED_CA_INVALID");
        var projected = target(product) ? binding.targetFields() : Map.<String, String>of();
        if (target.messaging.routeByKey && !projected.containsValue("routeByKey"))
            throw new IllegalArgumentException("MESSAGE_KEY_ROUTING_UNSUPPORTED");
        // Reserved legacy fields have distinct error codes even on another product's task.
        for (var option : RESERVED_OPTIONS) {
            String field = option.getKey();
            if ("tlsTrustCertsFilePath".equals(field) && scheme != null && trust != null && !trust.isEmpty()) continue;
            if (!projected.containsValue(field) && !Objects.equals(field(target.messaging, field), field(V1_DEFAULTS, field)))
                throw new IllegalArgumentException(option.getValue().code());
        }
        if (binding != null && binding.validateTargetProfile())
            MessageConnectors.require(product).provider().validateLegacyTask(targetSettings(target));
    }

    public static void validateTargetEndpoints(PipelineConfig.Target target) {
        String product = target.productId();
        var binding = BINDINGS.get(product);
        var endpoints = binding == null ? null : binding.targetEndpoint();
        var legacy = MessageConnectorV1.destination(product);
        var addresses = new ArrayList<String>();
        addresses.add(target.url);
        addresses.addAll(target.messaging.endpoints);
        try {
            for (String address : addresses) {
                var uri = URI.create(address);
                var schemes = endpoints == null ? legacy.schemes() : endpoints.schemes();
                if (uri.getHost() == null || uri.getUserInfo() != null || uri.getFragment() != null || uri.getQuery() != null
                        || !schemes.contains(uri.getScheme())
                        || endpoints != null && !endpoints.allowPath() && !uri.getPath().isEmpty())
                    throw new IllegalArgumentException();
                if (legacy != null) MessageConnectors.require(product).provider().validateLegacyEndpoint(address);
            }
        } catch (RuntimeException invalid) {
            throw new IllegalArgumentException("MESSAGE_ENDPOINT_INVALID");
        }
    }

    public static java.util.stream.Stream<String> diagnosticSourceAddresses(PipelineConfig config) {
        var binding = BINDINGS.get(config.effectiveSourceType());
        var profile = binding == null ? null : binding.source();
        if (profile == null || profile.diagnosticAddressScheme() == null || profile.fallbacksField() == null)
            return java.util.stream.Stream.empty();
        var options = field(config.source, profile.group());
        if (options == null || !(field(options, profile.fallbacksField()) instanceof List<?> addresses))
            return java.util.stream.Stream.empty();
        return addresses.stream().limit(32).map(address -> profile.diagnosticAddressScheme() + "://" + address);
    }

    public static void fingerprintSource(PipelineConfig config, Map<String, Object> output) {
        String product = config.effectiveSourceType();
        var profile = BINDINGS.get(product).source();
        output.put("sourceType", product);
        appendIdentity(product, field(config.source, profile.group()), profile.identity(), output);
    }

    public static Map<String, Object> fingerprintTarget(PipelineConfig.Target target) {
        var settings = target.messaging;
        var output = new TreeMap<String, Object>();
        output.put("stream", settings.stream);
        String product = target.productId();
        appendIdentity(product, settings, COMMON_TARGET_IDENTITY, output);
        if (settings.retainPublicationAttempts) output.put("retainPublicationAttempts", true);
        for (var receipt : RECEIPT_FINGERPRINTS) {
            if (dedicated(settings, receipt.enabledField())) output.put(receipt.enabledField(), receipt.fingerprintLiteral());
        }
        var legacy = MessageConnectorV1.destination(product);
        if (legacy != null && legacy.fingerprintReplicas()) output.put("replicas", settings.replicas);
        var binding = BINDINGS.get(product);
        if (binding != null && binding.targetIdentity() != null)
            appendIdentity(product, settings, binding.targetIdentity(), output);
        return output;
    }

    private static void appendIdentity(String product, Object settings, Map<String, IdentityField> fields, Map<String, Object> output) {
        fields.forEach((key, entry) -> {
            if (entry.members() != null) {
                var values = new TreeMap<String, Object>();
                appendIdentity(product, settings, entry.members(), values);
                output.put(key, values);
                return;
            }
            Object value = entry.field() == null ? null : field(settings, entry.field());
            boolean include = switch (entry.mode()) {
                case WHEN_PRESENT -> value != null;
                case WHEN_TRUE -> Boolean.TRUE.equals(value);
                case WHEN_NONEMPTY -> !((Collection<?>) value).isEmpty();
                case WHEN_NONZERO -> ((Number) value).longValue() != 0;
                default -> true;
            };
            if (!include) return;
            Object identity = switch (entry.mode()) {
                case SORTED_SET -> new TreeSet<>((Collection<?>) value);
                case EMPTY_AS_NULL -> "".equals(value) ? null : value;
                case CANONICAL_SOURCE_ADDRESS -> MessageSources.require(product).sourceAddressKey((String) value);
                default -> entry.literal() == null ? value : entry.literal();
            };
            output.put(key, identity);
        });
    }

    public static boolean nativeRelay(String source, String target) {
        return target(target) && target.equals(source) && BINDINGS.get(target).nativeRelay();
    }

    public static boolean uniqueTarget(String product) {
        return target(product) && BINDINGS.get(product).uniqueTarget();
    }

    public static boolean simpleSourceConnection(String product) {
        return source(product) && !BINDINGS.get(product).source().structuredConnection();
    }

    public static boolean simpleTargetConnection(String product) {
        return target(product) && !BINDINGS.get(product).structuredTargetConnection();
    }

    public static String probeCapability(String product) {
        return source(product) ? BINDINGS.get(product).source().probeCapability() : null;
    }

    public static void validateSourceOptions(Config.Source source, String product) {
        for (var binding : BINDINGS.values()) {
            var profile = binding.source();
            if (profile != null && field(source, profile.group()) != null && !binding.product().equals(product))
                throw new IllegalArgumentException(profile.optionsMismatchCode());
        }
    }

    public static void validateSource(PipelineConfig config) {
        String product = config.effectiveSourceType();
        var profile = BINDINGS.get(product).source();
        if (!List.of(profile.namespace()).equals(config.databases) || profile.boundedCapture()
                && (config.source.healthCheckMillis < 100 || config.maxTransactionRows < 1))
            throw new IllegalArgumentException(profile.invalidCode());
        MessageSources.require(product).validate(sourceSettings(config.source, profile));
        for (var target : config.targets) {
            if (target == null || (target.product != TargetProduct.PROVIDED_JDBC
                    && profile.additionalTargets().stream().noneMatch(productId -> productId.equals(target.productId())))
                    || target.existingForeignKeys
                    || target.explicitTablesOnly || target.tableRoutes == null || !target.tableRoutes.isEmpty()
                    || target.effectiveSyncMode() != PipelineConfig.SyncMode.INCREMENTAL_ONLY
                    || profile.managedTargetOnly() && target.reuseBusinessStructure())
                throw new IllegalArgumentException(profile.targetScopeCode());
        }
    }

    public static SourceAdapter open(PipelineConfig config, String generation) throws Exception {
        String product = config.effectiveSourceType();
        return MessageSources.require(product).open(sourceSettings(config.source, BINDINGS.get(product).source()),
                config.pipelineId, generation);
    }

    public static boolean canonicalTargetAddress(String product) {
        return target(product) && BINDINGS.get(product).canonicalTargetAddress();
    }

    public static MessageSourceProvider.Settings savedSourceSettings(String product, Config.Source source) {
        return sourceSettings(source, BINDINGS.get(product).source());
    }

    public static String physicalDestination(String product, String name, String binding) {
        return MessageConnectors.require(product).provider().physicalDestination(name, binding);
    }

    private static MessageSourceProvider.Settings sourceSettings(Config.Source source, Source profile) {
        Object group = field(source, profile.group());
        if (group == null) throw new IllegalArgumentException(profile.invalidCode());
        String endpoint = profile.endpointField().isEmpty() ? null : (String) field(group, profile.endpointField());
        List<?> configured = profile.fallbacksField() == null ? List.of() : (List<?>) field(group, profile.fallbacksField());
        if (configured == null || configured.stream().anyMatch(value -> !(value instanceof String)))
            throw new IllegalArgumentException(profile.invalidCode());
        var login = new MessageSourceProvider.Login(endpoint, source.username, source.password,
                configured.stream().map(String.class::cast).toList(), source.brokerCa);
        return new MessageSourceProvider.Settings(login, source.clusterId, options(group, profile.fields()));
    }

    public static ConnectorProvider.Settings targetSettings(PipelineConfig.Target target) {
        var messaging = target.messaging;
        return new ConnectorProvider.Settings(target.url, target.username, target.password, messaging.token,
                messaging.endpoints, Set.copyOf(target.mappings.values()),
                targetOptions(target, BINDINGS.get(target.productId()).targetFields()),
                messaging.connectTimeoutMillis, messaging.requestTimeoutMillis, messaging.autoCreate);
    }

    private static Map<String, String> options(Object input, Map<String, String> fields) {
        var options = new TreeMap<String, String>();
        fields.forEach((key, name) -> {
            Object value = field(input, name);
            if (value != null) options.put(key, optionValue(value));
        });
        return options;
    }

    private static Map<String, String> targetOptions(PipelineConfig.Target target, Map<String, String> fields) {
        var options = new TreeMap<String, String>();
        fields.forEach((key, name) -> {
            Object value = switch (name) {
                case "@targetId" -> target.id;
                case "@fixedAppend" -> target.fixedMessageAppend();
                case "@incrementalOnly" -> target.effectiveSyncMode() == PipelineConfig.SyncMode.INCREMENTAL_ONLY;
                default -> field(target.messaging, name);
            };
            if (value != null) options.put(key, optionValue(value));
        });
        return options;
    }

    private static String optionValue(Object value) {
        return value instanceof String || value instanceof Number || value instanceof Boolean
                ? value.toString() : Codec.encode(value);
    }

    private static Object field(Object settings, String name) {
        if (settings instanceof Config.Source source) return source.brokerSourceOptions(name);
        if (settings instanceof PipelineConfig.Messaging messaging && BrokerOptionsV1.targetOption(name))
            return Codec.JSON.convertValue(messaging.legacyBrokerOption(name), Object.class);
        if (settings instanceof ObjectNode options) return Codec.JSON.convertValue(options.get(name), Object.class);
        try {
            return settings.getClass().getField(name).get(settings);
        } catch (ReflectiveOperationException invalid) {
            throw new IllegalStateException("BROKER_MESSAGE_BINDINGS_INVALID", invalid);
        }
    }

    private static Map<String, Binding> load() {
        try (var input = BrokerMessageBindings.class
                .getResourceAsStream("/META-INF/rivomesh/broker-message-bindings-v1.json")) {
            if (input == null) return Map.of();
            var profiles = new TreeMap<String, Binding>();
            for (var binding : Model.JSON.readValue(input, Binding[].class)) {
                if (binding.product() == null || !binding.product().matches("[A-Z][A-Z0-9_]{0,31}")
                        || profiles.putIfAbsent(binding.product(), binding) != null)
                    throw new IllegalStateException("BROKER_MESSAGE_BINDINGS_INVALID");
            }
            return java.util.Collections.unmodifiableMap(profiles);
        } catch (IOException invalid) {
            throw new IllegalStateException("BROKER_MESSAGE_BINDINGS_INVALID", invalid);
        }
    }
}
