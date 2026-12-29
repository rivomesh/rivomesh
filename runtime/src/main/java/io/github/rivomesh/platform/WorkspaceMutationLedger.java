package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import io.github.rivomesh.api.WorkspaceMutation.*;
import io.github.rivomesh.cdc.Codec;
import java.io.IOException;
import java.time.Clock;
import java.time.Instant;
import java.util.*;

/** Expiration never transfers authority to retry a business operation. */
final class WorkspaceMutationLedger {
    enum Status { IN_FLIGHT, UNKNOWN, PENDING, APPLIED, REJECTED, ROLLED_BACK, COMMITTED_READBACK_FAILED, PARTIAL }
    record Claim(String digest,String requestId,String planId,String executor,String lease,String expiresAt,
                 String nativeId,List<Result> results,String observedAt) {
        Claim { results=List.copyOf(results); }
        @Override public String toString() { return "MutationClaim[redacted]"; }
    }
    record Admission(boolean dispatch, Claim claim, Status status) {}

    private final WorkspaceClaimStore store;
    private final String executor;
    private final Clock clock;
    WorkspaceMutationLedger(WorkspaceWriteStore store,String executor,Clock clock) {
        this(new WorkspaceClaimStore.Local(store),executor,clock);
    }

    WorkspaceMutationLedger(WorkspaceClaimStore store,String executor,Clock clock) {
        this.store=store;
        this.executor=executor;
        this.clock=clock;
    }

    private static String digest(Plan plan,String requestId,Path path) throws IOException {
        var canonical=Model.JSON.writer().with(com.fasterxml.jackson.databind.SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS);
        return Codec.sha256(canonical.writeValueAsString(List.of(requestId,path,plan.id(),plan.target(),
                plan.items(),plan.semantics(),plan.preview(),plan.expiresAt().toString())));
    }

    private static String key(Plan plan) { return "mutation-plan-"+Codec.sha256(plan.id()); }

    Status recordedStatus(Plan plan,Path path) throws IOException {
        var claim=store.find(key(plan));
        if (claim==null) return null;
        return observed(claim,digest(plan,plan.id(),path)).status();
    }

    Admission observed(Claim prior,String digest) {
        if (prior==null || !digest.equals(prior.digest())) throw conflict();
        return new Admission(false,prior,status(prior));
    }

    Admission claim(Plan plan,String requestId,Path path) throws IOException {
        if (requestId==null || !requestId.matches("[a-zA-Z0-9._-]{1,128}")) throw conflict();
        var target=plan.target();
        var requestKey="mutation-request-"+Codec.sha256(Model.JSON.writeValueAsString(List.of(
                target.tenant(),target.actor(),target.connection(),requestId)));
        var digest=digest(plan,requestId,path);
        synchronized (store.lock()) {
            var prior=store.find(key(plan));
            if (prior!=null) return observed(prior,digest);
            Instant now=clock.instant();
            if (!now.isBefore(plan.expiresAt())) throw conflict();
            var claim=new Claim(digest,requestId,plan.id(),executor,UUID.randomUUID().toString(),
                    now.plusSeconds(60).toString(),null,List.of(),null);
            if (!store.reserve(key(plan),requestKey,claim)) return observed(store.find(key(plan)),digest);
            return new Admission(true,claim,Status.IN_FLIGHT);
        }
    }

    Claim record(Plan plan,Path path,Claim expected,Receipt receipt) throws IOException {
        if (!executor.equals(expected.executor())) throw conflict();
        return persist(plan,path,expected,receipt);
    }

    /** A different node may only persist provider evidence for the original executor.
     * Do not hold a storage lock while performing the read-only provider lookup. */
    Admission reconcile(WorkspaceMutationPlans plans,Plan plan,Path path,String requestId,
                        Target current,WorkspaceExtensions.Scope scope) throws Exception {
        if (!plan.target().equals(current)) throw conflict();
        plans.checkLookup(current,scope);
        Claim saved;
        synchronized (store.lock()) {
            saved=observed(store.find(key(plan)),digest(plan,requestId,path)).claim();
        }
        if (saved.observedAt()==null) return new Admission(false,saved,status(saved));
        var prior=new Receipt(requestId,plan.id(),saved.executor(),saved.nativeId(),
                saved.results(),Instant.parse(saved.observedAt()));
        var resolved=plans.resolve(plan,scope,prior);
        var result=prior.equals(resolved) ? saved : persist(plan,path,saved,resolved);
        return new Admission(false,result,status(result));
    }

    private Claim persist(Plan plan,Path path,Claim expected,Receipt receipt) throws IOException {
        synchronized (store.lock()) {
            var current=store.find(key(plan));
            if (current==null || !current.equals(expected)
                    || !current.digest().equals(digest(plan,current.requestId(),path))) throw conflict();
            WorkspaceMutationPlans.verify(plan,current.requestId(),current.executor(),receipt);
            if (current.observedAt()!=null) {
                var prior=new Receipt(current.requestId(),current.planId(),current.executor(),current.nativeId(),
                        current.results(),Instant.parse(current.observedAt()));
                WorkspaceMutationPlans.verifyProgress(prior,receipt);
            }
            var updated=new Claim(current.digest(),current.requestId(),current.planId(),current.executor(),current.lease(),
                    current.expiresAt(),receipt.nativeOperationId(),receipt.results(),receipt.observedAt().toString());
            if (!store.replace(key(plan),current,updated)) throw conflict();
            return updated;
        }
    }

    private Status status(Claim claim) {
        if (claim.results().isEmpty())
            return clock.instant().isBefore(Instant.parse(claim.expiresAt())) ? Status.IN_FLIGHT : Status.UNKNOWN;
        var states=EnumSet.noneOf(State.class);
        claim.results().forEach(item->states.add(item.state()));
        if (states.contains(State.UNKNOWN)) return Status.UNKNOWN;
        if (states.contains(State.PENDING)) return Status.PENDING;
        if (states.size()>1) return Status.PARTIAL;
        return Status.valueOf(states.iterator().next().name());
    }

    private static TaskService.Conflict conflict() { return new TaskService.Conflict("WORKSPACE_MUTATION_CONFLICT"); }
}
