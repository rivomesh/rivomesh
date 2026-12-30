package io.github.rivomesh.platform;

import io.github.rivomesh.api.WorkspaceMutation.*;
import java.time.*;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.Base64;
import org.apache.ratis.protocol.*;
import java.util.List;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import static io.github.rivomesh.platform.WorkspaceMutationPlansTest.*;
import static io.github.rivomesh.platform.WorkspaceMutationLedger.Status;
import static org.junit.jupiter.api.Assertions.*;

class WorkspaceMutationLedgerTest {
    @TempDir java.nio.file.Path home;
    final Plan plan=new Plan("id",TARGET,ITEMS,Semantics.ASYNC,"update",END);

    WorkspaceMutationLedger reopen(Instant now) {
        return new WorkspaceMutationLedger(new WorkspaceWriteStore(home,"node"),"node",Clock.fixed(now,ZoneOffset.UTC));
    }

    @Test void sealedReviewBindsActorAndSurvivesRestart() throws Exception {
        var fixture=new Fixture();
        var plans=new WorkspaceMutationPlans(WorkspaceExtensions.index(List.of(fixture)),Clock.fixed(NOW,ZoneOffset.UTC));
        var paths=java.util.Set.of(Path.SUBMIT);
        var local=new WorkspaceClaimStore.Local(new WorkspaceWriteStore(home,"node"));
        var reviews=new WorkspaceMutationReviews(local,plans);
        var preview=plans.preview(TARGET,ITEMS,ALL,paths,END);
        String id=preview.plan().id();
        var proposed=reviews.submit(preview,TARGET,ALL,paths,"actor");
        assertThrows(TaskService.Conflict.class,()->reviews.submit(preview,TARGET,ALL,paths,"actor"));
        assertThrows(TaskService.Conflict.class,()->reviews.read(target("v2"),id));
        assertThrows(IllegalArgumentException.class,()->reviews.decide(TARGET,id,
                WorkspaceMutationReviews.State.APPROVED,ALL,paths,"actor","r1",true));
        var restart=new WorkspaceMutationReviews(new WorkspaceClaimStore.Local(new WorkspaceWriteStore(home,"node")),plans);
        assertEquals(proposed,restart.read(TARGET,id));
        restart.decide(TARGET,id,WorkspaceMutationReviews.State.REJECTED,ALL,paths,"reviewer","r1",true);
        assertThrows(TaskService.Conflict.class,()->reviews.decide(TARGET,id,
                WorkspaceMutationReviews.State.APPROVED,ALL,paths,"reviewer","r1",true));
        assertEquals(WorkspaceMutationReviews.State.REJECTED,reviews.read(TARGET,id).state());
    }

    @Test void authorizationFailureNeverConsumesARequest() throws Exception {
        class Writer extends Fixture implements io.github.rivomesh.api.WorkspaceMutation.Executor {
            int calls;
            public void validateBinding(Binding binding, Plan plan) { assertEquals(plan.target(),binding.target()); }
            public Receipt dispatch(Binding binding, Plan plan, String requestId, String node) {
                calls++;
                var rows=plan.items().stream().map(item->new Result(item.handle(),State.APPLIED,1L,"ok")).toList();
                return new Receipt(requestId,plan.id(),node,null,rows,NOW);
            }
        }
        var fixture=new Writer();
        var login=new io.github.rivomesh.api.NativeSnapshotProvider.Login("fixture","actor","secret",null);
        var binding=new Binding(TARGET,login,"approved");
        var plans=new WorkspaceMutationPlans(WorkspaceExtensions.index(List.of(fixture)),Clock.fixed(NOW,ZoneOffset.UTC));
        var paths=java.util.Set.of(Path.SUBMIT,Path.DIRECT);
        var preview=plans.preview(TARGET,ITEMS,ALL,paths,END);
        var approval=plans.approve(preview,TARGET,ALL,paths,"reviewer","v1",true);
        var ledger=reopen(NOW);
        fixture.governed=true;
        assertThrows(IllegalArgumentException.class,()->plans.execute(ledger,"request",preview,null,
                binding,ALL,paths,"actor","v1",true));
        assertThrows(IllegalArgumentException.class,()->plans.execute(ledger,"request",preview,approval,
                binding,ALL,paths,"actor","v1",false));
        assertEquals(0,fixture.calls);
        var first=plans.execute(ledger,"request",preview,approval,binding,ALL,paths,"actor","v1",true);
        assertEquals(Status.APPLIED,first.status());
        var replay=plans.execute(ledger,"request",preview,approval,binding,ALL,paths,"actor","v1",true);
        assertFalse(replay.dispatch());
        assertEquals(first.claim().results(),replay.claim().results());
        assertEquals(1,fixture.calls);
    }

    @Test void onlyOneDispatchEvenIfAcknowledgementIsLost() throws Exception {
        var ledger=reopen(NOW);
        try (var pool=Executors.newFixedThreadPool(4)) {
            Callable<Boolean> call=()->ledger.claim(plan,"request",Path.SUBMIT).dispatch();
            var replies=pool.invokeAll(List.of(call,call,call,call));
            int count=0;
            for (var reply:replies) if (reply.get()) count++;
            assertEquals(1,count);
        }
        var restarted=reopen(END.plusSeconds(1));
        var replay=restarted.claim(plan,"request",Path.SUBMIT);
        assertFalse(replay.dispatch());
        assertEquals(Status.UNKNOWN,replay.status());
        assertThrows(TaskService.Conflict.class,()->ledger.claim(plan,"other",Path.SUBMIT));
        assertThrows(TaskService.Conflict.class,()->ledger.claim(plan,"request",Path.DIRECT));
        var other=new Plan("id2",TARGET,ITEMS,Semantics.ASYNC,"update",END);
        assertThrows(TaskService.Conflict.class,()->ledger.claim(other,"request",Path.SUBMIT));
    }

    @Test void partialOutcomeSurvivesRestartAndRejectsStaleEvidence() throws Exception {
        var ledger=reopen(NOW);
        var claim=ledger.claim(plan,"request",Path.DIRECT).claim();
        var first=new Result("one",State.APPLIED,1L,"ok");
        var pending=new Receipt("request","id","node","native",
                List.of(first,new Result("two",State.PENDING,null,"wait")),NOW);
        var accepted=ledger.record(plan,Path.DIRECT,claim,pending);
        var restart=reopen(NOW);
        assertEquals(Status.PENDING,restart.claim(plan,"request",Path.DIRECT).status());
        var finalReceipt=new Receipt("request","id","node","native",
                List.of(first,new Result("two",State.REJECTED,null,"conflict")),END);
        assertThrows(TaskService.Conflict.class,()->restart.record(plan,Path.DIRECT,claim,finalReceipt));
        restart.record(plan,Path.DIRECT,accepted,finalReceipt);
        var replay=reopen(END).claim(plan,"request",Path.DIRECT);
        assertEquals(Status.PARTIAL,replay.status());
        assertFalse(replay.dispatch());
        assertEquals(finalReceipt.results(),replay.claim().results());
    }
    @Test void rollbackAndConfirmedCommitWithMissingReadbackAreDistinctAndNeverRedispatched() throws Exception {
        var ledger=reopen(NOW);
        for (var outcome:List.of(State.ROLLED_BACK,State.COMMITTED_READBACK_FAILED)) {
            var tx=new Plan(outcome.name(),TARGET,ITEMS,Semantics.ATOMIC,"update",END);
            var claim=ledger.claim(tx,tx.id(),Path.DIRECT).claim();
            var results=ITEMS.stream().map(i->new Result(i.handle(),outcome,null,"diagnostic")).toList();
            ledger.record(tx,Path.DIRECT,claim,new Receipt(tx.id(),tx.id(),"node",null,results,NOW));
            var recovered=reopen(END).claim(tx,tx.id(),Path.DIRECT);
            assertEquals(outcome.name(),recovered.status().name());
            assertFalse(recovered.dispatch());
        }
    }

    @Test void oneDispatchAndNoReplayAfterLeaderLoss() throws Exception {
        var sockets = new java.util.ArrayList<ServerSocket>();
        var peers = new java.util.ArrayList<RaftPeer>();
        try {
            for (int i = 0; i < 3; i++) {
                var socket = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"));
                sockets.add(socket);
                peers.add(RaftPeer.newBuilder().setId("mutation-" + i)
                        .setAddress("127.0.0.1:" + socket.getLocalPort()).build());
            }
        } finally {
            for (var socket : sockets) socket.close();
        }
        var group = RaftGroup.valueOf(RaftGroupId.randomId(), peers);
        var cipher = new ControlCipher(Base64.getEncoder().encodeToString(new byte[32]), "test", "workspace-mutations");
        var stores = new java.util.ArrayList<RatisControlStore>();
        try {
            for (var peer : peers)
                stores.add(new RatisControlStore(home.resolve(peer.getId().toString()), group, peer, 20));
            int leader = awaitLeader(stores);
            var ledgers=new java.util.ArrayList<WorkspaceMutationLedger>();
            for (int i=0;i<stores.size();i++)
                ledgers.add(new WorkspaceMutationLedger(new WorkspaceClaimStore.Replicated(stores.get(i),cipher),
                        "node-"+i,Clock.fixed(NOW,ZoneOffset.UTC)));
            var approvalService=new WorkspaceMutationPlans(WorkspaceExtensions.index(List.of(new Fixture())),
                    Clock.fixed(NOW,ZoneOffset.UTC));
            var paths=java.util.Set.of(Path.SUBMIT);
            var preview=approvalService.preview(TARGET,ITEMS,ALL,paths,END);
            var reviews=stores.stream().map(store->new WorkspaceMutationReviews(
                    new WorkspaceClaimStore.Replicated(store,cipher),approvalService)).toList();
            reviews.get(leader).submit(preview,TARGET,ALL,paths,"actor");
            var approved=reviews.get((leader+1)%3).decide(TARGET,preview.plan().id(),
                    WorkspaceMutationReviews.State.APPROVED,ALL,paths,"reviewer","auth",true);
            assertEquals(approved,reviews.get((leader+2)%3).read(TARGET,preview.plan().id()));
            var start=new CyclicBarrier(3);
            WorkspaceMutationLedger.Admission winner=null;
            try (var pool=Executors.newFixedThreadPool(3)) {
                var requests=new java.util.ArrayList<Future<WorkspaceMutationLedger.Admission>>();
                for (var ledger:ledgers) requests.add(pool.submit(()->{
                    start.await(10,TimeUnit.SECONDS);
                    return ledger.claim(plan,"race",Path.SUBMIT);
                }));
                for (var result:requests) {
                    var admission=result.get(30,TimeUnit.SECONDS);
                    if (admission.dispatch()) {
                        assertNull(winner);
                        winner=admission;
                    }
                }
            }
            assertNotNull(winner);
            var original=winner.claim();
            int owner=Integer.parseInt(original.executor().substring(5));
            var receipt=new Receipt("race","id",original.executor(),"native",
                    List.of(new Result("one",State.APPLIED,1L,"ok"),
                            new Result("two",State.PENDING,null,"pending")),NOW);
            var pending=ledgers.get(owner).record(plan,Path.SUBMIT,original,receipt);
            var uncertain=new Plan("lost",TARGET,ITEMS,Semantics.ATOMIC,"update",END);
            assertTrue(ledgers.get(leader).claim(uncertain,"lost",Path.DIRECT).dispatch());
            stores.set(leader,null).close();
            int next=awaitLeader(stores);
            assertEquals(approved,reviews.get(next).read(TARGET,preview.plan().id()));
            var survivor=new WorkspaceMutationLedger(new WorkspaceClaimStore.Replicated(stores.get(next),cipher),
                    "restarted",Clock.fixed(END.plusSeconds(5),ZoneOffset.UTC));
            var replay=survivor.claim(plan,"race",Path.SUBMIT);
            assertFalse(replay.dispatch());
            assertEquals(pending,replay.claim());
            assertEquals(Status.PENDING,replay.status());
            assertThrows(TaskService.Conflict.class,()->survivor.record(plan,Path.SUBMIT,pending,receipt));
            var fixture=new Fixture();
            var plans=new WorkspaceMutationPlans(WorkspaceExtensions.index(List.of(fixture)),Clock.fixed(END,ZoneOffset.UTC));
            fixture.evidence=new Receipt("race","id",original.executor(),"wrong",
                    List.of(receipt.results().getFirst(),new Result("two",State.APPLIED,1L,"ok")),END);
            assertThrows(IllegalArgumentException.class,()->survivor.reconcile(plans,plan,Path.SUBMIT,"race",TARGET,ALL));
            assertEquals(pending,survivor.claim(plan,"race",Path.SUBMIT).claim());
            fixture.evidence=new Receipt("race","id",original.executor(),"native",fixture.evidence.results(),END);
            var observed=survivor.reconcile(plans,plan,Path.SUBMIT,"race",TARGET,ALL);
            assertFalse(observed.dispatch());
            assertEquals(Status.APPLIED,observed.status());
            assertEquals(original.executor(),observed.claim().executor());
            assertEquals(Status.APPLIED,ledgers.get(next).claim(plan,"race",Path.SUBMIT).status());
            var lost=survivor.claim(uncertain,"lost",Path.DIRECT);
            assertFalse(lost.dispatch());
            assertEquals(Status.UNKNOWN,lost.status());
            assertThrows(TaskService.Conflict.class,()->ledgers.get(next).claim(uncertain,"race",Path.DIRECT));
        } finally {
            for (var store : stores) if (store != null) store.close();
        }
    }

    private static int awaitLeader(List<RatisControlStore> stores) throws Exception {
        for (int attempt = 0; attempt < 100; attempt++) {
            for (int i = 0; i < stores.size(); i++) {
                if (stores.get(i) != null && stores.get(i).leader()) return i;
            }
            Thread.sleep(100);
        }
        throw new AssertionError("No Ratis leader");
    }
}
