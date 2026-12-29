package io.github.rivomesh.platform;

import io.github.rivomesh.api.WorkspaceExtension.Action;
import io.github.rivomesh.api.WorkspaceMutation;
import io.github.rivomesh.api.WorkspaceMutation.*;
import java.time.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class WorkspaceMutationPlansTest {
    static final Instant NOW = Instant.EPOCH;
    static final Instant END = NOW.plusSeconds(60);
    static final Set<Action> YES = Set.of(Action.UPDATE);
    static final WorkspaceExtensions.Scope ALL = new WorkspaceExtensions.Scope(YES,YES,YES,YES,YES,YES,YES);
    static final Target TARGET = target("v1");
    static Target target(String revision) {
        return new Target("tenant","actor","auth","connection",revision,"test","table","generation","schema",Action.UPDATE);
    }
    static final Value PRICE = new Value("decimal","numeric","text",Presence.VALUE,"120.000");
    static final List<Item> ITEMS = List.of(new Item("one","v1",Map.of(),Map.of("price",PRICE)),
            new Item("two","v2",Map.of(),Map.of("price",PRICE)));

    static class Fixture implements WorkspaceMutation, WorkspaceMutation.Resolver {
        Receipt evidence;
        public Receipt resolve(String requestId, Plan plan, String nativeOperationId) { return evidence; }
        String template="update";
        boolean replace, governed;
        public Descriptor descriptor() { return new Descriptor("test","mutation.plan",1,View.JSON,YES,2); }
        public Value normalize(Value value) { return value; }
        public Decision assess(Target target, List<Item> items) {
            return new Decision(governed ? Set.of(Path.SUBMIT) : Set.of(Path.SUBMIT,Path.DIRECT),Set.of(),END);
        }
        public Plan preview(String id,Target target,List<Item> items,Instant expiry) {
            return new Plan(id,target,replace?items.reversed():items,Semantics.ATOMIC,template,expiry);
        }
    }

    final Fixture fixture = new Fixture();
    final WorkspaceExtensions index = WorkspaceExtensions.index(List.of(fixture));
    final WorkspaceMutationPlans plans = new WorkspaceMutationPlans(index,Clock.fixed(NOW,ZoneOffset.UTC));
    final Set<Path> submit = Set.of(Path.SUBMIT);

    @Test void frozenPlanRequiresSamePayloadUnexpiredAndStillPermittedPath() {
        var paths = EnumSet.of(Path.SUBMIT);
        var frozen = new WorkspaceReviewPolicy.FrozenPlan<>("sensitive", END, paths);
        paths.add(Path.DIRECT);
        var current = new WorkspaceReviewPolicy.FrozenPlan<>("sensitive", END, paths);
        assertTrue(frozen.accepts(current, Path.SUBMIT, NOW));
        assertFalse(frozen.accepts(current, Path.DIRECT, NOW));
        assertFalse(current.accepts(frozen, Path.DIRECT, NOW));
        assertFalse(frozen.accepts(current, Path.SUBMIT, END));
        assertFalse(frozen.accepts(new WorkspaceReviewPolicy.FrozenPlan<>("changed", END, paths), Path.SUBMIT, NOW));
        assertFalse(frozen.accepts(new WorkspaceReviewPolicy.FrozenPlan<>("sensitive", END.plusSeconds(1), paths), Path.SUBMIT, NOW));
        assertFalse(frozen.toString().contains("sensitive"));
    }

    @Test void dispatchFailureCannotReplayOrLeakDetails(@org.junit.jupiter.api.io.TempDir java.nio.file.Path home)
            throws Exception {
        class Lost extends Fixture implements WorkspaceMutation.Executor {
            int calls;
            public void validateBinding(Binding binding, Plan plan) {
                if (!binding.resource().equals("approved")) throw new IllegalArgumentException();
            }
            public Receipt dispatch(Binding binding, Plan plan, String id, String node) throws Exception {
                calls++;
                throw new java.io.IOException("sensitive provider detail");
            }
        }
        var lost = new Lost();
        var clock = Clock.fixed(NOW,ZoneOffset.UTC);
        var service = new WorkspaceMutationPlans(WorkspaceExtensions.index(List.of(lost)),clock);
        var login = new io.github.rivomesh.api.NativeSnapshotProvider.Login("fixture","actor","secret",null);
        var binding = new Binding(TARGET,login,"approved");
        var preview = service.preview(TARGET,ITEMS,ALL,submit,END);
        var approval = service.approve(preview,TARGET,ALL,submit,"reviewer","auth",true);
        var ledger = new WorkspaceMutationLedger(new WorkspaceWriteStore(home,"node"),"node",clock);
        assertThrows(IllegalArgumentException.class,()->service.execute(ledger,"id",preview,approval,
                new Binding(TARGET,login,"wrong"),ALL,submit,"actor","auth",true));
        assertThrows(IllegalArgumentException.class,()->service.execute(ledger,"id",preview,null,
                binding,ALL,submit,"actor","auth",true));
        assertEquals(0,lost.calls);
        var first = service.execute(ledger,"id",preview,approval,binding,ALL,submit,"actor","auth",true);
        assertEquals(WorkspaceMutationLedger.Status.UNKNOWN,first.status());
        assertEquals(2,first.claim().results().size());
        assertTrue(first.claim().results().stream().allMatch(row ->
                row.code().equals("WORKSPACE_MUTATION_OUTCOME_UNKNOWN") && row.affected()==null));
        var restart = new WorkspaceMutationLedger(new WorkspaceWriteStore(home,"node"),"node",clock);
        assertEquals(first,service.execute(restart,"id",preview,approval,binding,ALL,submit,"actor","auth",true));
        assertEquals(1,lost.calls);
    }

    @Test void previewBindsPolicyVersionExpiryAndArguments() {
        var input = new ArrayList<>(ITEMS);
        var stored = plans.preview(TARGET,input,ALL,submit,END.plusSeconds(1));
        input.clear();
        assertEquals(ITEMS,stored.plan().items());
        assertEquals(END,stored.plan().expiresAt());
        assertEquals(submit,stored.paths());
        plans.approve(stored,TARGET,ALL,submit,"other","auth",true);
        assertThrows(IllegalArgumentException.class,()->plans.checkDirect(stored,TARGET,ALL,Set.of(Path.DIRECT),"actor"));
        assertThrows(IllegalArgumentException.class,()->plans.approve(stored,target("v2"),ALL,submit,"other","auth",true));
        var expired = new WorkspaceMutationPlans(index,Clock.fixed(END,ZoneOffset.UTC));
        assertThrows(IllegalArgumentException.class,()->expired.approve(stored,TARGET,ALL,submit,"other","auth",true));
        fixture.template="other";
        assertThrows(IllegalArgumentException.class,()->plans.approve(stored,TARGET,ALL,submit,"other","auth",true));
        fixture.replace=true;
        assertThrows(IllegalArgumentException.class,()->plans.preview(TARGET,ITEMS,ALL,submit,END));
        assertFalse(PRICE.toString().contains("120"));
        assertThrows(IllegalArgumentException.class,()->new Value("text","varchar","text",Presence.NULL,""));
    }

    @Test void approvalIsSeparateAndCannotAuthorizeDirectExecution() {
        var paths=Set.of(Path.DIRECT,Path.SUBMIT);
        var direct=plans.preview(TARGET,ITEMS,ALL,paths,END);
        plans.checkDirect(direct,TARGET,ALL,paths,"actor");
        fixture.governed=true;
        assertThrows(IllegalArgumentException.class,()->plans.checkDirect(direct,TARGET,ALL,paths,"actor"));
        var proposal=plans.preview(TARGET,ITEMS,ALL,paths,END);
        assertEquals(submit,proposal.paths());
        assertThrows(IllegalArgumentException.class,()->plans.approve(proposal,TARGET,ALL,paths,"actor","v1",true));
        assertThrows(IllegalArgumentException.class,()->plans.approve(proposal,TARGET,ALL,paths,"other","v1",false));
        var approval=plans.approve(proposal,TARGET,ALL,paths,"other","v1",true);
        plans.checkExecution(approval,TARGET,ALL,paths,"actor","v1",true);
        assertThrows(IllegalArgumentException.class,()->plans.checkExecution(approval,TARGET,ALL,paths,"other","v1",true));
        assertThrows(IllegalArgumentException.class,()->plans.checkExecution(approval,TARGET,ALL,paths,"actor","v2",true));
        assertThrows(IllegalArgumentException.class,()->plans.checkExecution(approval,TARGET,ALL,paths,"actor","v1",false));
    }

    @Test void lookupCannotReplaceAnOperationOrUndoConfirmedItems() throws Exception {
        var plan=new Plan("id",TARGET,ITEMS,Semantics.ASYNC,"update",END);
        var first=new Result("one",State.APPLIED,1L,"ok");
        var second=new Result("two",State.REJECTED,null,"conflict");
        var prior=new Receipt("request","id","executor","operation",
                List.of(first,new Result("two",State.PENDING,null,"pending")),NOW);
        fixture.evidence=new Receipt("request","id","executor","other",List.of(first,second),END);
        assertThrows(IllegalArgumentException.class,()->plans.resolve(plan,ALL,prior));
        fixture.evidence=new Receipt("request","id","executor","operation",
                List.of(new Result("one",State.UNKNOWN,null,"lost"),second),END);
        assertThrows(IllegalArgumentException.class,()->plans.resolve(plan,ALL,prior));
        fixture.evidence=new Receipt("request","id","executor","operation",List.of(first,second),END);
        var done=plans.resolve(plan,ALL,prior);
        assertEquals(fixture.evidence,done);
        fixture.evidence=null;
        assertSame(done,plans.resolve(plan,ALL,done));
    }

    @Test void receiptsRequireExactItemCoverageAndExecutionSemantics() {
        var applied=new Result("one",State.APPLIED,1L,"ok");
        var failed=new Result("two",State.REJECTED,null,"conflict");
        var partial=new Receipt("request","id","node",null,List.of(applied,failed),NOW);
        var atomic=new Plan("id",TARGET,ITEMS,Semantics.ATOMIC,"update",END);
        var individual=new Plan("id",TARGET,ITEMS,Semantics.PER_ITEM,"update",END);
        assertThrows(IllegalArgumentException.class,()->WorkspaceMutationPlans.verify(atomic,"request","node",partial));
        assertEquals(partial,WorkspaceMutationPlans.verify(individual,"request","node",partial));
        assertThrows(IllegalArgumentException.class,()->WorkspaceMutationPlans.verify(individual,"other","node",partial));
        var async=new Plan("id",TARGET,ITEMS,Semantics.ASYNC,"update",END);
        var pending=List.of(applied,new Result("two",State.PENDING,null,"waiting"));
        assertThrows(IllegalArgumentException.class,()->WorkspaceMutationPlans.verify(async,"request","node",
                new Receipt("request","id","node",null,pending,NOW)));
        WorkspaceMutationPlans.verify(async,"request","node",new Receipt("request","id","node","native",pending,NOW));
        assertThrows(IllegalArgumentException.class,()->WorkspaceMutationPlans.verify(async,"request","node",
                new Receipt("request","id","node","native",List.of(applied),NOW)));
    }
}
