package io.github.rivomesh.platform;

import io.github.rivomesh.cdc.PublicationReceiptProtocol;
import io.github.rivomesh.MessageRecoveryV1;
import io.github.rivomesh.Model;
import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.cdc.PublicationHistory;
import io.github.rivomesh.cdc.JdbcJournal;
import io.github.rivomesh.cdc.MessageNoticePlanning;
import io.github.rivomesh.cdc.PublicationOwnership;

import java.io.IOException;
import java.util.List;
import java.util.UUID;

import static io.github.rivomesh.platform.RatisControlStore.Change;
import static io.github.rivomesh.platform.RatisControlStore.Mutation;
import static io.github.rivomesh.platform.RatisControlStore.Status;

/** Establishes the local journal's first-send identity before granting a Ratis Worker access. */
final class RatisPublicationHistory {
    private static final int MAX_ATTEMPTS = 8;

    @FunctionalInterface
    interface InitialVersion {
        String find() throws Exception;
    }

    private final RatisNodeDirectory nodes;
    private final RatisControlStore store;
    private final ControlCipher cipher;

    RatisPublicationHistory(RatisNodeDirectory nodes, ControlCipher cipher) {
        this.nodes = nodes;
        store = nodes.controlStore();
        this.cipher = cipher;
    }

    PublicationOwnership.Grant grant(PublicationOwnership.Scope scope, ControlStore.Lease lease,
                                     PublicationHistory.Origin origin) throws IOException {
        var member = nodes.publicationMember(scope, lease);
        return PublicationReceiptProtocol.require().issueGrant(member, origin, cipher::signature);
    }

    PublicationOwnership.Grant prepare(PublicationOwnership.Scope scope, PipelineConfig pipeline,
                                       ControlStore.Lease lease, InitialVersion initial) throws Exception {
        if (pipeline.targets.stream().anyMatch(target -> target.physicalMessageTarget()
                && target.messaging.physicalTopic == null)) {
            throw new TaskService.Conflict(MessageRecoveryV1.code("PHYSICAL_ROUTE_REQUIRED_FOR_ALL_TARGETS"));
        }

        var enrollment = enroll(scope, lease, initial);
        var origin = enrollment.origin();
        boolean pending = PublicationHistoryEnrollments.operations().matchesPhase(origin, PublicationHistory.Phase.PENDING,
                enrollment.phaseSignature(), cipher::matches);
        var prepared = grant(scope, lease, origin);
        pipeline.prepareLocalDirectory();
        var settings = pending ? pipeline.journalSettings() : pipeline.existingJournalSettings();
        settings.publicationOwnershipGrant = prepared;
        // Separate local journal I/O from the quorum update. A retry verifies the same original generation.
        try (var journal = new JdbcJournal(settings)) {
            journal.preparePublicationHistoryOrigin(pipeline.fingerprint(), pipeline.subscribers(), pending);
        }
        markReady(scope, lease, origin);
        return grant(scope, lease, origin);
    }

    String fixedProof(PublicationOwnership.Scope scope, MessageNoticePlanning.Prepared plan) throws IOException {
        var enrolled = verified(store.value(key(scope.task())), scope);
        var operations = PublicationHistoryEnrollments.operations();
        if (!enrolled.origin().generation().equals(plan.failure().journalGeneration())
                || !operations.matchesPhase(enrolled.origin(), PublicationHistory.Phase.READY, enrolled.phaseSignature(), cipher::matches))
            throw changed();
        return operations.fixedProof(enrolled.origin(), plan.controlTopic(), cipher::signature);
    }

    private PublicationHistory.Enrollment enroll(PublicationOwnership.Scope scope, ControlStore.Lease lease, InitialVersion initial)
            throws Exception {
        String key = key(scope.task());
        PublicationHistory.Enrollment pending = null;
        for (int attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
            var value = store.value(key);
            if (value.revision() != 0) return verified(value, scope);
            if (pending == null)
                pending = PublicationHistoryEnrollments.operations().enroll(scope.authorityId(), scope.task(),
                        scope.ownerDirectory(), initial.find(), cipher::signature);
            if (commit(scope, lease, new Change(key, 0, Model.JSON.writeValueAsString(pending)))) return pending;
        }
        throw new ControlStore.Unavailable();
    }

    private void markReady(PublicationOwnership.Scope scope, ControlStore.Lease lease, PublicationHistory.Origin origin)
            throws IOException {
        String key = key(scope.task());
        for (int attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
            var before = store.value(key);
            var current = verified(before, scope);
            if (!origin.equals(current.origin())) throw changed();
            var operations = PublicationHistoryEnrollments.operations();
            if (operations.matchesPhase(origin, PublicationHistory.Phase.READY, current.phaseSignature(), cipher::matches)) return;
            var ready = new PublicationHistory.Enrollment(origin,
                    operations.signPhase(origin, PublicationHistory.Phase.READY, cipher::signature));
            if (commit(scope, lease, new Change(key, before.revision(), Model.JSON.writeValueAsString(ready)))) return;
        }
        throw new ControlStore.Unavailable();
    }

    private boolean commit(PublicationOwnership.Scope scope, ControlStore.Lease lease, Change change) throws IOException {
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

    private PublicationHistory.Enrollment verified(RatisControlStore.Value value, PublicationOwnership.Scope scope) throws IOException {
        if (value.revision() == 0 || value.value().isEmpty()) throw changed();
        var enrolled = Model.JSON.readValue(value.value(), PublicationHistory.Enrollment.class);
        var origin = enrolled.origin();
        var operations = PublicationHistoryEnrollments.operations();
        if (origin == null || !scope.authorityId().equals(origin.authority()) || !scope.task().equals(origin.task())
                || !scope.ownerDirectory().equals(origin.directory()) || !operations.verifies(origin, cipher::matches)
                || !operations.matchesPhase(origin, PublicationHistory.Phase.PENDING, enrolled.phaseSignature(), cipher::matches)
                && !operations.matchesPhase(origin, PublicationHistory.Phase.READY, enrolled.phaseSignature(), cipher::matches))
            throw changed();
        return enrolled;
    }

    private static String key(String task) {
        return PublicationHistoryEnrollments.operations().controlKey(AuditStore.hash(task));
    }

    private static TaskService.Conflict changed() {
        return new TaskService.Conflict(MessageRecoveryV1.code("HISTORY_ORIGIN_AUTHORITY_CHANGED"));
    }
}
