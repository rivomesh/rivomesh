package io.github.rivomesh.platform;

import io.github.rivomesh.api.WorkspaceMutation;
import io.github.rivomesh.api.WorkspaceMutation.*;
import java.time.Clock;
import java.time.Instant;
import java.util.*;
import java.util.stream.Collectors;

/** Server-side policy boundary. Never reconstruct an approved plan from the client. */
final class WorkspaceMutationPlans {
    private final WorkspaceExtensions extensions;
    private final Clock clock;

    WorkspaceMutationPlans(WorkspaceExtensions extensions, Clock clock) {
        this.extensions = extensions;
        this.clock = clock;
    }

    record Preview(Plan plan, Set<Path> paths) {
        Preview { paths = Set.copyOf(paths); }

        WorkspaceReviewPolicy.FrozenPlan<Plan> frozen() {
            return new WorkspaceReviewPolicy.FrozenPlan<>(plan,plan.expiresAt(),paths);
        }
    }

    Preview preview(Target target, List<Item> input, WorkspaceExtensions.Scope scope,
                            Set<Path> authorized, Instant deadline) {
        return compile(UUID.randomUUID().toString(),target,List.copyOf(input),scope,authorized,deadline);
    }

    Preview previewReplacement(Binding binding,String original,String replacement,WorkspaceExtensions.Scope scope,
                               Set<Path> authorized,Instant deadline) throws Exception {
        if (authorized.isEmpty() || !clock.instant().isBefore(deadline)) throw denied();
        var target=binding.target();
        if (!(extensions.mutation(target,scope).implementation() instanceof ResourceChange provider)
                || !provider.resourceHandle(binding.resource()).equals(target.handle())) throw denied();
        var snapshot=provider.capture(binding,original,replacement);
        if (!target.handle().equals(snapshot.handle())) throw denied();
        return preview(target,List.of(snapshot),scope,authorized,deadline);
    }

    private Preview compile(String id, Target target, List<Item> input, WorkspaceExtensions.Scope scope,
                                    Set<Path> authorized, Instant deadline) {
        if (authorized.isEmpty() || !clock.instant().isBefore(deadline)) throw denied();
        var entry = extensions.mutation(target,scope);
        if (input.isEmpty() || input.size()>entry.descriptor().rowLimit()) throw denied();
        var provider = (WorkspaceMutation) entry.implementation();
        for (var item : input) {
            for (var fields : List.of(item.expected(),item.proposed()))
                for (var value : fields.values())
                    if (!value.equals(provider.normalize(value))) throw denied();
        }
        var decision = provider.assess(target,input);
        var paths = EnumSet.noneOf(Path.class);
        paths.addAll(authorized);
        paths.retainAll(decision.paths());
        var expiry = deadline.isBefore(decision.expiresAt()) ? deadline : decision.expiresAt();
        if (paths.isEmpty() || !clock.instant().isBefore(expiry)) throw denied();
        var plan = provider.preview(id,target,input,expiry);
        if (!id.equals(plan.id()) || !target.equals(plan.target()) || !input.equals(plan.items())
                || !expiry.equals(plan.expiresAt()) || !clock.instant().isBefore(expiry)) throw denied();
        return new Preview(plan,paths);
    }

    record Approval(Preview preview, String reviewer, String revision) {}

    Approval approve(Preview stored, Target current, WorkspaceExtensions.Scope proposerScope,
                     Set<Path> authorized, String reviewer, String reviewerRevision, boolean mayApprove) {
        if (!mayApprove || !WorkspaceReviewPolicy.independent(current.actor(),reviewer)
                || reviewerRevision==null || reviewerRevision.isBlank()) throw denied();
        recheck(stored,current,proposerScope,authorized,Path.SUBMIT);
        return new Approval(stored,reviewer,reviewerRevision);
    }

    void checkExecution(Approval approval, Target current, WorkspaceExtensions.Scope scope,
                        Set<Path> authorized, String executor, String reviewerRevision, boolean mayApprove) {
        if (!mayApprove || !approval.revision().equals(reviewerRevision)
                || !WorkspaceReviewPolicy.mayExecute(current.actor(),approval.reviewer(),executor)) throw denied();
        recheck(approval.preview(),current,scope,authorized,Path.SUBMIT);
    }

    void checkDirect(Preview stored, Target current, WorkspaceExtensions.Scope scope,
                     Set<Path> authorized, String executor) {
        if (!current.actor().equals(executor)) throw denied();
        recheck(stored,current,scope,authorized,Path.DIRECT);
    }

    void recheck(Preview stored, Target current, WorkspaceExtensions.Scope scope,
                 Set<Path> authorized, Path path) {
        var plan = stored.plan();
        if (!stored.paths().contains(path) || !plan.target().equals(current)) throw denied();
        var fresh = compile(plan.id(),current,plan.items(),scope,authorized,plan.expiresAt());
        if (!stored.frozen().accepts(fresh.frozen(),path,clock.instant())) throw denied();
    }

    WorkspaceMutationLedger.Admission claimReviewed(WorkspaceMutationLedger ledger, String requestId,
            Approval approval, Target current, WorkspaceExtensions.Scope scope, Set<Path> authorized,
            String executor, String reviewerRevision, boolean mayApprove) throws java.io.IOException {
        checkExecution(approval,current,scope,authorized,executor,reviewerRevision,mayApprove);
        return ledger.claim(approval.preview().plan(),requestId,Path.SUBMIT);
    }

    WorkspaceMutationLedger.Admission claimDirect(WorkspaceMutationLedger ledger, String requestId,
            Preview preview, Target current, WorkspaceExtensions.Scope scope, Set<Path> authorized,
            String executor) throws java.io.IOException {
        checkDirect(preview,current,scope,authorized,executor);
        return ledger.claim(preview.plan(),requestId,Path.DIRECT);
    }

    /** Only the first successful claim can reach a product. A replay reads the stored result. */
    WorkspaceMutationLedger.Admission execute(WorkspaceMutationLedger ledger, String requestId,
            Preview preview, Approval approval, Binding binding, WorkspaceExtensions.Scope scope,
            Set<Path> authorized, String actor, String reviewerRevision, boolean mayApprove) throws java.io.IOException {
        Target current = binding.target();
        Path path = approval == null ? Path.DIRECT : Path.SUBMIT;
        if (approval == null) {
            checkDirect(preview,current,scope,authorized,actor);
        } else {
            if (!approval.preview().equals(preview)) throw denied();
            checkExecution(approval,current,scope,authorized,actor,reviewerRevision,mayApprove);
        }
        var plan = preview.plan();
        if (!(extensions.mutation(current,scope).implementation() instanceof WorkspaceMutation.Executor provider))
            throw denied();
        provider.validateBinding(binding,plan);
        var admission = ledger.claim(plan,requestId,path);
        if (!admission.dispatch()) return admission;
        var claim = admission.claim();
        Receipt receipt;
        try {
            receipt = verify(plan,requestId,claim.executor(),
                    provider.dispatch(binding,plan,requestId,claim.executor()));
        } catch (Exception failure) {
            if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
            var results = plan.items().stream()
                    .map(item -> new Result(item.handle(),State.UNKNOWN,null,"WORKSPACE_MUTATION_OUTCOME_UNKNOWN"))
                    .toList();
            receipt = new Receipt(requestId,plan.id(),claim.executor(),null,results,clock.instant());
        }
        var saved = ledger.record(plan,path,claim,receipt);
        return ledger.observed(saved,claim.digest());
    }

    static Receipt verify(Plan plan, String requestId, String executor, Receipt receipt) {
        var handles = plan.items().stream().map(Item::handle).collect(Collectors.toSet());
        if (!plan.id().equals(receipt.planId()) || !receipt.requestId().equals(requestId)
                || !receipt.executor().equals(executor)
                || !handles.equals(receipt.results().stream().map(Result::handle).collect(Collectors.toSet())))
            throw denied();
        var states = receipt.results().stream().map(Result::state).collect(Collectors.toSet());
        if (plan.semantics()==Semantics.ATOMIC && states.size()!=1) throw denied();
        if (states.contains(State.PENDING) && (plan.semantics()!=Semantics.ASYNC
                || receipt.nativeOperationId()==null || receipt.nativeOperationId().isBlank())) throw denied();
        return receipt;
    }

    void checkLookup(Target target, WorkspaceExtensions.Scope scope) {
        extensions.mutation(target,scope);
    }

    /** Resolve only the original operation. A failed lookup cannot authorize a new submission. */
    Receipt resolve(Plan stored, WorkspaceExtensions.Scope scope, Receipt prior) throws Exception {
        verify(stored,prior.requestId(),prior.executor(),prior);
        var entry = extensions.mutation(stored.target(),scope);
        if (prior.results().stream().allMatch(WorkspaceMutationPlans::terminal)) return prior;
        if (!(entry.implementation() instanceof Resolver resolver)
                || prior.nativeOperationId()==null || prior.nativeOperationId().isBlank()) throw denied();
        var fresh = verify(stored,prior.requestId(),prior.executor(),
                resolver.resolve(prior.requestId(),stored,prior.nativeOperationId()));
        verifyProgress(prior,fresh);
        return fresh;
    }

    static void verifyProgress(Receipt prior,Receipt fresh) {
        if (!Objects.equals(prior.nativeOperationId(),fresh.nativeOperationId())
                || fresh.observedAt().isBefore(prior.observedAt())) throw denied();
        var confirmed = prior.results().stream().filter(WorkspaceMutationPlans::terminal).toList();
        if (!fresh.results().containsAll(confirmed)) throw denied();
    }

    private static boolean terminal(Result result) {
        return switch (result.state()) {
            case APPLIED, REJECTED, ROLLED_BACK, COMMITTED_READBACK_FAILED -> true;
            case UNKNOWN, PENDING -> false;
        };
    }

    private static IllegalArgumentException denied() {
        return new IllegalArgumentException("WORKSPACE_MUTATION_INVALID");
    }
}
