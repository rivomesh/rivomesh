package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import io.github.rivomesh.api.WorkspaceMutation.*;
import io.github.rivomesh.cdc.Codec;
import java.io.IOException;
import java.time.Instant;
import java.util.*;

/** Bounded encrypted preview slots. A slot and its directory generation change in one Raft mutation.
 * A preview never proves approval or dispatch. Those records have independent CAS transitions. */
final class ReplicatedWorkspacePreviews {
    private static final String ROOT="workspace-write/mutations/scalar/";
    private static final String DIRECTORY=ROOT+"active";
    private final RatisControlStore store;
    private final ControlCipher cipher;
    private final Runnable guard;
    private record Slot(int number,String id,String actor,String binding,long expires) {}
    record Frozen(WorkspaceMutationReviews.Proposal snapshot,Set<Path> paths,String resource,
                  TenantDirectory.SessionScope applicant) {
        @Override public String toString(){return "Frozen[redacted]";}
    }
    ReplicatedWorkspacePreviews(WorkspaceClaimStore.Replicated claims,Runnable guard){
        store=claims.store();
        cipher=claims.cipher();
        this.guard=guard;
    }
    private static String binding(String tenant,String connection){
        return Codec.sha256(tenant+"\n"+connection);
    }
    private List<Slot> active(RatisControlStore.Value value,Instant now)throws IOException{
        if(value.revision()==0)return List.of();
        var slots=Model.JSON.readValue(cipher.open(DIRECTORY,value.value()),Slot[].class);
        return Arrays.stream(slots).filter(s->s.expires()>now.toEpochMilli()).toList();
    }
    private RatisControlStore.Change change(String key,long revision,Object value)throws IOException{
        return new RatisControlStore.Change(key,revision,cipher.seal(key,Model.JSON.writeValueAsString(value)));
    }
    void remember(WorkspaceMutationPlans.Preview preview,String resource,TenantDirectory.SessionScope scope)throws IOException{
        var plan=preview.plan();
        var target=plan.target();
        var snapshot=new WorkspaceMutationReviews.Proposal(plan.id(),target,plan.items(),plan.semantics(),
                plan.preview(),plan.expiresAt().toString(),WorkspaceMutationReviews.State.PROPOSED,null,null,null);
        var frozen=new Frozen(snapshot,preview.paths(),resource,scope);
        String actor=Codec.sha256(target.actor());
        for(int attempt=0;attempt<8;attempt++){
            guard.run();
            var prior=store.value(DIRECTORY);
            var slots=new ArrayList<>(active(prior,Instant.now()));
            if(slots.size()>=512||slots.stream().filter(s->actor.equals(s.actor())).count()>=64)
                throw new TaskService.Conflict("WORKSPACE_WRITE_LIMIT");
            var taken=new BitSet();
            slots.forEach(s->taken.set(s.number()));
            int number=taken.nextClearBit(0);
            slots.add(new Slot(number,plan.id(),actor,binding(target.tenant(),target.connection()),plan.expiresAt().toEpochMilli()));
            String key=ROOT+number;
            var mutation=new RatisControlStore.Mutation(UUID.randomUUID(),List.of(
                    change(DIRECTORY,prior.revision(),slots),change(key,store.value(key).revision(),frozen)));
            if(store.mutate(mutation).status()==RatisControlStore.Status.APPLIED)return;
        }
        throw new TaskService.Conflict("WORKSPACE_WRITE_BUSY");
    }
    List<Frozen> read(String tenant,String connection,String ticket,Instant now)throws IOException{
        guard.run();
        String binding=binding(tenant,connection);
        var result=new ArrayList<Frozen>();
        for(var slot:active(store.value(DIRECTORY),now)){
            if(!binding.equals(slot.binding())||ticket!=null&&!ticket.equals(slot.id()))continue;
            String key=ROOT+slot.number();
            var frozen=Model.JSON.readValue(cipher.open(key,store.value(key).value()),Frozen.class);
            var plan=frozen.snapshot();
            if(slot.id().equals(plan.id())&&tenant.equals(plan.target().tenant())
                    &&connection.equals(plan.target().connection())&&now.isBefore(Instant.parse(plan.expiresAt())))
                result.add(frozen);
        }
        return result;
    }
}
