package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.Model;
import io.github.rivomesh.PipelineConfig.BusinessStructurePolicy;
import io.github.rivomesh.PipelineConfig.SyncMode;
import io.github.rivomesh.cdc.TargetProduct;
import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.Semaphore;

/** Produces a reviewable draft using a typed, closed set of metadata and diagnostic codes. */
final class WorkspaceAdvice {
    enum Intent { DRAFT, DIAGNOSE }
    enum DestinationStructure { NEW, EXISTING, UNKNOWN }
    enum Tip {
        REVIEW_SOURCE_ACCESS, REVIEW_DESTINATION_ACCESS, REVIEW_CAPTURE_CONFIGURATION,
        REVIEW_EXISTING_STRUCTURE, REVIEW_MESSAGE_FORMAT, RUN_TASK_PREFLIGHT
    }
    enum CheckId {
        LOGIN, CONNECTION_DATABASE, SOURCE_READ, SOURCE_CDC, MYSQL_BINARY_LOG, MYSQL_ROW_FORMAT,
        MYSQL_FULL_ROW_IMAGE, MYSQL_GTID, POSTGRESQL_LOGICAL_WAL, POSTGRESQL_PRIMARY, POSTGRESQL_REPLICATION_ROLE,
        POSTGRESQL_SOURCE_VERSION, POSTGRESQL_UTF8, ORACLE_CDB_ROOT, ORACLE_ARCHIVELOG_PRIMARY, ORACLE_FORCE_SUPPLEMENTAL_LOGGING,
        ORACLE_LOGMINER_PRIVILEGE, ORACLE_LOGMINER_METADATA, ORACLE_ARCHIVE_METADATA, SQLSERVER_DATABASE_CDC,
        SQLSERVER_SNAPSHOT_ISOLATION, SQLSERVER_WRITABLE_DATABASE, DESTINATION_CATALOG,
        DESTINATION_BUSINESS_SCHEMA, DESTINATION_MANAGED_SCHEMA, DESTINATION_DDL, DESTINATION_WRITE, DESTINATION_RECEIPT
    }

    record Reference(String id, String revision) {}
    record Signal(ConnectionRegistry.Role role, CheckId checkId, ConnectionRoleChecks.Status status) {}
    record Evidence(TargetProduct sourceProduct, TargetProduct sinkProduct, Intent intent,
                    DestinationStructure destinationStructure, List<Signal> signals,
                    List<SyncMode> allowedModes, List<BusinessStructurePolicy> allowedPolicies) {}

    record Draft(SyncMode syncMode, BusinessStructurePolicy businessStructurePolicy) {}
    record Result(Intent intent, Draft draft, List<Tip> tips, List<Signal> diagnostics) {}
    record Observation(TargetProduct product, List<ConnectionRoleChecks.Check> checks) {}

    interface Inspector {
        Observation inspect(Reference reference, ConnectionRegistry.Role role, boolean preflight) throws IOException;
        void recheck(Reference reference, ConnectionRegistry.Role role) throws IOException;
    }

    @FunctionalInterface
    interface ModelProvider {
        JsonNode generate(Evidence evidence) throws IOException, InterruptedException;
    }

    private final ModelProvider provider;
    private final Semaphore active = new Semaphore(2);

    WorkspaceAdvice(ModelProvider provider) {
        this.provider = Objects.requireNonNull(provider);
    }

    static Inspector local(ConnectionRegistry registry, String executor) {
        return new Inspector() {
            @Override public Observation inspect(Reference reference, ConnectionRegistry.Role role, boolean preflight)
                    throws IOException {
                var definition = registry.binding(reference.id(), reference.revision()).forRole(role);
                TargetProduct product = TargetProduct.valueOf(definition.product());
                if (!preflight || !ConnectionRoleChecks.supports(product.name())) return new Observation(product, List.of());
                var input = Model.JSON.createObjectNode().put("expectedRevision", reference.revision()).put("role", role.name());
                var result = registry.preflight(reference.id(), input, executor);
                var checks = ((List<?>) result.get("checks")).stream().map(ConnectionRoleChecks.Check.class::cast).toList();
                return new Observation(product, checks);
            }

            @Override public void recheck(Reference reference, ConnectionRegistry.Role role) throws IOException {
                registry.binding(reference.id(), reference.revision()).forRole(role);
            }
        };
    }

    Result propose(JsonNode input, AccessControl.Principal actor, String executor, Inspector inspector,
                   Runnable reauthorize) throws IOException {
        requireAccess(actor, executor);
        fields(input, "consent", "intent", "source", "sink", "destinationStructure");
        if (!input.get("consent").isBoolean() || !input.get("consent").booleanValue()) {
            throw new IllegalArgumentException("WORKSPACE_ADVICE_CONSENT_REQUIRED");
        }
        Intent intent = parseEnum(Intent.class, input.get("intent"));
        DestinationStructure structure = parseEnum(DestinationStructure.class, input.get("destinationStructure"));
        Reference source = reference(input.get("source"));
        Reference sink = reference(input.get("sink"));
        if (!active.tryAcquire()) throw new TaskService.Conflict("WORKSPACE_ADVICE_BUSY");
        try {
            reauthorize.run();
            boolean preflight = intent == Intent.DIAGNOSE;
            var sourceObservation = inspector.inspect(source, ConnectionRegistry.Role.SOURCE, preflight);
            var sinkObservation = inspector.inspect(sink, ConnectionRegistry.Role.SINK, preflight);
            var evidence = evidence(intent, structure, sourceObservation, sinkObservation);
            recheck(inspector, source, sink, reauthorize);
            Result result = suggestion(evidence);
            recheck(inspector, source, sink, reauthorize);
            return result;
        } finally {
            active.release();
        }
    }

    static void requireAccess(AccessControl.Principal actor, String executor) {
        if (actor == null || executor == null || !actor.administers() || !actor.node(executor)) {
            throw new SecurityException("FORBIDDEN");
        }
    }

    private static void recheck(Inspector inspector, Reference source, Reference sink, Runnable reauthorize)
            throws IOException {
        reauthorize.run();
        inspector.recheck(source, ConnectionRegistry.Role.SOURCE);
        inspector.recheck(sink, ConnectionRegistry.Role.SINK);
    }

    private static Evidence evidence(Intent intent, DestinationStructure structure, Observation source, Observation sink) {
        var signals = new ArrayList<Signal>();
        signals(signals, ConnectionRegistry.Role.SOURCE, source.checks());
        signals(signals, ConnectionRegistry.Role.SINK, sink.checks());

        boolean messageSource = source.product().messaging();
        boolean messageSink = sink.product().messaging();
        var modes = messageSource || messageSink ? List.of(SyncMode.INCREMENTAL_ONLY)
                : List.of(SyncMode.SNAPSHOT_AND_INCREMENTAL, SyncMode.SNAPSHOT_ONLY);
        boolean existing = !messageSink && (sink.product() == TargetProduct.POSTGRESQL || sink.product() == TargetProduct.MYSQL);
        List<BusinessStructurePolicy> policies = existing && structure == DestinationStructure.EXISTING
                ? List.of(BusinessStructurePolicy.USE_EXISTING)
                : List.of(BusinessStructurePolicy.CREATE_IF_MISSING);
        return new Evidence(source.product(), sink.product(), intent, structure, List.copyOf(signals), modes, policies);
    }

    private static void signals(List<Signal> target, ConnectionRegistry.Role role, List<ConnectionRoleChecks.Check> checks) {
        for (var check : checks) {
            try {
                target.add(new Signal(role, CheckId.valueOf(check.id()), check.status()));
            } catch (IllegalArgumentException unknownCode) {
                // The model gets only explicitly approved IDs and statuses.
            }
        }
    }

    private Result suggestion(Evidence evidence) {
        JsonNode result;
        try {
            result = provider.generate(evidence);
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new TaskService.Conflict("WORKSPACE_ADVICE_MODEL_UNAVAILABLE");
        } catch (IOException | RuntimeException failure) {
            throw new TaskService.Conflict("WORKSPACE_ADVICE_MODEL_UNAVAILABLE");
        }

        try {
            fields(result, "syncMode", "businessStructurePolicy", "tips");
            SyncMode mode = parseEnum(SyncMode.class, result.get("syncMode"));
            BusinessStructurePolicy policy = parseEnum(BusinessStructurePolicy.class, result.get("businessStructurePolicy"));
            var supplied = result.get("tips");
            if (!evidence.allowedModes().contains(mode) || !evidence.allowedPolicies().contains(policy)
                    || !supplied.isArray() || supplied.size() > Tip.values().length) throw invalid();
            var tips = new LinkedHashSet<Tip>();
            for (JsonNode item : supplied) {
                if (!tips.add(parseEnum(Tip.class, item))) throw invalid();
            }
            tips.add(Tip.RUN_TASK_PREFLIGHT);
            if (evidence.destinationStructure() == DestinationStructure.EXISTING) tips.add(Tip.REVIEW_EXISTING_STRUCTURE);
            Draft draft = evidence.intent() == Intent.DRAFT ? new Draft(mode, policy) : null;
            return new Result(evidence.intent(), draft, List.copyOf(tips), evidence.signals());
        } catch (IllegalArgumentException invalid) {
            throw new TaskService.Conflict("WORKSPACE_ADVICE_MODEL_INVALID");
        }
    }

    private static Reference reference(JsonNode node) {
        fields(node, "id", "revision");
        String id = node.get("id").textValue();
        String revision = node.get("revision").textValue();
        if (id == null || !id.matches("[a-z0-9][a-z0-9._-]{0,63}") || revision == null || revision.length() != 36) {
            throw invalid();
        }
        if (!UUID.fromString(revision).toString().equals(revision)) throw invalid();
        return new Reference(id, revision);
    }

    private static void fields(JsonNode node, String... names) {
        if (node == null || !node.isObject() || node.size() != names.length) throw invalid();
        for (String name : names) if (!node.hasNonNull(name)) throw invalid();
    }

    private static <E extends Enum<E>> E parseEnum(Class<E> type, JsonNode node) {
        if (node == null || !node.isTextual() || node.textValue().length() > 48) throw invalid();
        try {
            return Enum.valueOf(type, node.textValue());
        } catch (IllegalArgumentException unknown) {
            throw invalid();
        }
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("WORKSPACE_ADVICE_REQUEST_INVALID");
    }
}
