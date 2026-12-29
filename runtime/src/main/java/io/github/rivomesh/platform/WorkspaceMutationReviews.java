package io.github.rivomesh.platform;

import io.github.rivomesh.api.WorkspaceMutation.*;
import io.github.rivomesh.cdc.Codec;

import java.io.IOException;
import java.time.Instant;
import java.util.List;
import java.util.Set;

/** Review freezes the proposed change. Credentials are resolved only at execution. */
final class WorkspaceMutationReviews {
    enum State { DIRECT, PROPOSED, APPROVED, REJECTED, CANCELLED }

    record Proposal(String id, Target target, List<Item> items, Semantics semantics, String preview,
                    String expiresAt, State state, String reviewer, String reviewerRevision, TenantDirectory.SessionScope reviewerScope) {
        Proposal { items = List.copyOf(items); }
        WorkspaceMutationPlans.Preview stored() {
            var plan = new Plan(id,target,items,semantics,preview,Instant.parse(expiresAt));
            return new WorkspaceMutationPlans.Preview(plan,Set.of(state==State.DIRECT ? Path.DIRECT : Path.SUBMIT));
        }
        @Override public String toString() { return "Proposal[" + id + "," + state + "]"; }
    }

    private final WorkspaceClaimStore store;
    private final WorkspaceMutationPlans plans;

    WorkspaceMutationReviews(WorkspaceClaimStore store,WorkspaceMutationPlans plans) {
        this.store=store;
        this.plans=plans;
    }

    private static String key(Target target,String id) {
        return "mutation-review-"+Codec.sha256(target.tenant()+"\n"+target.connection()+"\n"+id);
    }

    Proposal submit(WorkspaceMutationPlans.Preview preview, Target current, WorkspaceExtensions.Scope scope,
                    Set<Path> authorized, String actor) throws IOException {
        return reserve(preview,current,scope,authorized,actor,Path.SUBMIT);
    }

    Proposal reserve(WorkspaceMutationPlans.Preview preview, Target current, WorkspaceExtensions.Scope scope,
                     Set<Path> authorized, String actor, Path path) throws IOException {
        if (!current.actor().equals(actor)) throw conflict();
        plans.recheck(preview,current,scope,authorized,path);
        var plan=preview.plan();
        var proposal=new Proposal(plan.id(),current,plan.items(),plan.semantics(),plan.preview(),
                plan.expiresAt().toString(),path==Path.SUBMIT ? State.PROPOSED : State.DIRECT,null,null,null);
        if (!store.review(key(current,plan.id()),null,proposal)) throw conflict();
        return proposal;
    }

    Proposal find(Target current,String id) throws IOException {
        var saved=store.review(key(current,id));
        if(saved!=null&&(!saved.id().equals(id)||!saved.target().equals(current)))throw conflict();
        return saved;
    }

    Proposal read(Target current,String id) throws IOException {
        var proposal=store.review(key(current,id));
        if (proposal==null || !proposal.id().equals(id) || !current.equals(proposal.target())) throw conflict();
        return proposal;
    }

    Proposal decide(Target current,String id,State decision,WorkspaceExtensions.Scope scope,Set<Path> authorized,
                    String actor,String revision,boolean mayApprove) throws IOException {
        return decide(current,id,decision,scope,authorized,actor,revision,mayApprove,null);
    }

    Proposal decide(Target current,String id,State decision,WorkspaceExtensions.Scope scope,Set<Path> authorized,
                    String actor,String revision,boolean mayApprove,TenantDirectory.SessionScope reviewerScope) throws IOException {
        var before=read(current,id);
        if (before.state()!=State.PROPOSED) throw conflict();
        switch (decision) {
            case CANCELLED -> {
                if (!current.actor().equals(actor)) throw conflict();
            }
            case APPROVED -> plans.approve(before.stored(),current,scope,authorized,actor,revision,mayApprove);
            case REJECTED -> {
                if (!mayApprove || !WorkspaceReviewPolicy.independent(current.actor(),actor)
                        || revision==null || revision.isBlank()) throw conflict();
            }
            default -> throw conflict();
        }
        var after=new Proposal(id,current,before.items(),before.semantics(),before.preview(),
                before.expiresAt(),decision,actor,revision,reviewerScope);
        if (!store.review(key(current,id),before,after)) throw conflict();
        return after;
    }

    WorkspaceMutationLedger.Admission execute(WorkspaceMutationLedger ledger,String id,Binding binding,
            WorkspaceExtensions.Scope scope,Set<Path> authorized,String actor,String reviewerRevision,
            boolean mayApprove) throws IOException {
        var proposal=read(binding.target(),id);
        var preview=proposal.stored();
        if (proposal.state()==State.DIRECT)
            return plans.execute(ledger,id,preview,null,binding,scope,authorized,actor,null,false);
        if (proposal.state()!=State.APPROVED) throw conflict();
        var approval=new WorkspaceMutationPlans.Approval(preview,proposal.reviewer(),proposal.reviewerRevision());
        return plans.execute(ledger,id,preview,approval,binding,scope,authorized,actor,reviewerRevision,mayApprove);
    }

    private static TaskService.Conflict conflict() { return new TaskService.Conflict("WORKSPACE_MUTATION_CONFLICT"); }
}
