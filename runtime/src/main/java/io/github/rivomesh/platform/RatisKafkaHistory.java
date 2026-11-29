package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.JdbcJournal;
import io.github.rivomesh.cdc.KafkaNoticePlanning;
import io.github.rivomesh.cdc.TargetProduct;
import io.github.rivomesh.cdc.KafkaHistoryOrigin;
import io.github.rivomesh.cdc.KafkaPhysicalReceipt;

import java.io.IOException;
import java.util.List;
import java.util.UUID;

import static io.github.rivomesh.platform.RatisControlStore.Change;
import static io.github.rivomesh.platform.RatisControlStore.Mutation;
import static io.github.rivomesh.platform.RatisControlStore.Status;

/** Establishes the local journal's first-send identity before granting a Ratis Worker access. */
final class RatisKafkaHistory {
    private static final int MAX_ATTEMPTS = 8;

    @FunctionalInterface
    interface InitialVersion {
        String find() throws Exception;
    }

    record Enrollment(KafkaHistoryOrigin origin, String phaseSignature) {}

    private final RatisNodeDirectory nodes;
    private final RatisControlStore store;
    private final ControlCipher cipher;

    RatisKafkaHistory(RatisNodeDirectory nodes, ControlCipher cipher) {
        this.nodes = nodes;
        store = nodes.controlStore();
        this.cipher = cipher;
    }

    KafkaPhysicalReceipt.Grant grant(KafkaPhysicalReceipt.Scope scope, ControlStore.Lease lease,
                                     KafkaHistoryOrigin origin) throws IOException {
        var member = nodes.kafkaMember(scope, lease);
        var witness = new KafkaPhysicalReceipt.MemberWitness(member, cipher.signature(member.signatureDomain()));
        return new KafkaPhysicalReceipt.Grant(scope, cipher.signature(scope.keyDomain()), witness, origin,
                origin == null ? null : cipher.signature(origin.intentKeyDomain()));
    }

    KafkaPhysicalReceipt.Grant prepare(KafkaPhysicalReceipt.Scope scope, PipelineConfig pipeline,
                                       ControlStore.Lease lease, InitialVersion initial) throws Exception {
        if (pipeline.targets.stream().anyMatch(target -> target.product == TargetProduct.KAFKA
                && target.messaging.physicalTopic == null)) {
            throw new TaskService.Conflict("KAFKA_PHYSICAL_ROUTE_REQUIRED_FOR_ALL_TARGETS");
        }

        var enrollment = enroll(scope, lease, initial);
        var origin = enrollment.origin();
        boolean pending = cipher.matches(origin.pendingDomain(), enrollment.phaseSignature());
        var prepared = grant(scope, lease, origin);
        pipeline.prepareLocalDirectory();
        var settings = pending ? pipeline.journalSettings() : pipeline.existingJournalSettings();
        settings.kafkaPhysicalGrant = prepared;
        // Separate local journal I/O from the quorum update. A retry verifies the same original generation.
        try (var journal = new JdbcJournal(settings)) {
            journal.prepareKafkaHistoryOrigin(pipeline.fingerprint(), pipeline.subscribers(), pending);
        }
        markReady(scope, lease, origin);
        return grant(scope, lease, origin);
    }

    String fixedProof(KafkaPhysicalReceipt.Scope scope, KafkaNoticePlanning.Prepared plan) throws IOException {
        var enrolled = verified(store.value(key(scope.task())), scope);
        var origin = enrolled.origin();
        if (!cipher.matches(origin.readyDomain(), enrolled.phaseSignature())
                || !origin.generation().equals(plan.failure().journalGeneration())) {
            throw changed();
        }
        return Codec.sha256(cipher.signature("ratis-kafka-notice-history-v1\n"
                + Codec.encode(List.of(origin, plan.controlTopic()))));
    }

    private Enrollment enroll(KafkaPhysicalReceipt.Scope scope, ControlStore.Lease lease, InitialVersion initial)
            throws Exception {
        String key = key(scope.task());
        KafkaHistoryOrigin candidate = null;
        for (int attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
            var value = store.value(key);
            if (value.revision() != 0) return verified(value, scope);
            if (candidate == null) {
                String version = initial.find();
                String generation = UUID.randomUUID().toString();
                String signature = cipher.signature(KafkaHistoryOrigin.signatureDomain(scope.authorityId(),
                        scope.task(), scope.ownerDirectory(), version, generation));
                candidate = new KafkaHistoryOrigin(scope.authorityId(), scope.task(), scope.ownerDirectory(),
                        version, generation, signature);
            }
            var pending = new Enrollment(candidate, cipher.signature(candidate.pendingDomain()));
            if (commit(scope, lease, new Change(key, 0, Model.JSON.writeValueAsString(pending)))) return pending;
        }
        throw new ControlStore.Unavailable();
    }

    private void markReady(KafkaPhysicalReceipt.Scope scope, ControlStore.Lease lease, KafkaHistoryOrigin origin)
            throws IOException {
        String key = key(scope.task());
        for (int attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
            var before = store.value(key);
            var current = verified(before, scope);
            if (!origin.equals(current.origin())) throw changed();
            if (cipher.matches(origin.readyDomain(), current.phaseSignature())) return;
            var ready = new Enrollment(origin, cipher.signature(origin.readyDomain()));
            if (commit(scope, lease, new Change(key, before.revision(), Model.JSON.writeValueAsString(ready)))) return;
        }
        throw new ControlStore.Unavailable();
    }

    private boolean commit(KafkaPhysicalReceipt.Scope scope, ControlStore.Lease lease, Change change) throws IOException {
        var ownership = nodes.ownership(scope.task(), lease);
        var owner = ownership.owner();
        if (!lease.nodeId.equals(owner.nodeId()) || !scope.ownerDirectory().equals(owner.directoryId())
                || owner.placement() != null || owner.transfer() != null && !owner.transfer().complete()) {
            throw new ControlStore.Fenced();
        }
        return store.mutate(new Mutation(UUID.randomUUID(),
                List.of(change, nodes.ownershipGuard(ownership), nodes.registrationGuard(lease))))
                .status() == Status.APPLIED;
    }

    private Enrollment verified(RatisControlStore.Value value, KafkaPhysicalReceipt.Scope scope) throws IOException {
        if (value.revision() == 0 || value.value().isEmpty()) throw changed();
        var enrolled = Model.JSON.readValue(value.value(), Enrollment.class);
        var origin = enrolled.origin();
        if (origin == null || !scope.authorityId().equals(origin.authority()) || !scope.task().equals(origin.task())
                || !scope.ownerDirectory().equals(origin.directory())
                || !cipher.matches(origin.signatureDomain(), origin.signature())
                || !cipher.matches(origin.pendingDomain(), enrolled.phaseSignature())
                && !cipher.matches(origin.readyDomain(), enrolled.phaseSignature())) {
            throw changed();
        }
        return enrolled;
    }

    private static String key(String task) {
        return "kafka/history/" + AuditStore.hash(task);
    }

    private static TaskService.Conflict changed() {
        return new TaskService.Conflict("KAFKA_HISTORY_ORIGIN_AUTHORITY_CHANGED");
    }
}
