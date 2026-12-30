package io.github.rivomesh.platform;

import io.github.rivomesh.api.WorkspaceExtension.Action;
import io.github.rivomesh.api.WorkspaceMutation.*;
import io.github.rivomesh.cdc.RedisStringMutation;
import java.time.*;
import java.util.*;
import redis.clients.jedis.Jedis;

public final class RedisReviewProbe {
    static void check(boolean valid) { if (!valid) throw new AssertionError(); }
    static Value text(String value) { return new Value("TEXT","string","UTF-8",Presence.VALUE,value); }
    public static void main(String[] args) throws Exception {
        var clock=Clock.systemUTC();
        var extensions=WorkspaceExtensions.discover(RedisReviewProbe.class.getClassLoader());
        var plans=new WorkspaceMutationPlans(extensions,clock);
        var actions=Set.of(Action.UPDATE);
        var scope=new WorkspaceExtensions.Scope(actions,actions,actions,actions,actions,actions,actions);
        String key="fixture:1";
        var target=new Target("default","actor","v1","redis","r1","REDIS",RedisStringMutation.handle(key),"gen","string",Action.UPDATE);
        var provider=(RedisStringMutation)extensions.mutation(target,scope).implementation();
        var paths=Set.of(Path.SUBMIT);
        var home=java.nio.file.Path.of(args[1]);
        try (var db=new Jedis("127.0.0.1",Integer.parseInt(args[0]))) {
            db.set("other","原值");
            for (int i=0;i<4;i++) {
                var ledger=new WorkspaceMutationLedger(new WorkspaceWriteStore(home,"node"),"node",clock);
                db.psetex(key,60000,"原值");
                long expiry=db.pexpireTime(key);
                var item=new Item(target.handle(),Long.toString(expiry),Map.of("value",text("原值")),
                        Map.of("value",text("新值")));
                var preview=plans.preview(target,List.of(item),scope,paths,clock.instant().plusSeconds(30));
                var approved=plans.approve(preview,target,scope,paths,"reviewer","auth",true);
                var revoked=new WorkspaceExtensions.Scope(actions,actions,actions,actions,actions,Set.of(),actions);
                try {
                    plans.checkExecution(approved,target,revoked,paths,"actor","auth",true);
                    throw new AssertionError("revoked object accepted");
                } catch (IllegalArgumentException denied) {
                    check("WORKSPACE_MUTATION_INVALID".equals(denied.getMessage()));
                }
                check("原值".equals(db.get(key)) && expiry==db.pexpireTime(key));
                if (i==1) db.set(key,"concurrent");
                if (i==2) db.pexpireAt(key,expiry+5000);
                String id="request-"+i;
                plans.checkExecution(approved,target,scope,paths,"actor","auth",true);
                var claim=ledger.claim(approved.preview().plan(),id,Path.SUBMIT);
                check(claim.dispatch());
                try {
                    provider.execute(db,"other",target,preview.plan(),id,"node");
                    throw new AssertionError("substituted key accepted");
                } catch (IllegalArgumentException denied) {
                    check("原值".equals(db.get("other")));
                }
                Receipt receipt;
                if (i==3) {
                    try (var lost=new Jedis("127.0.0.1",Integer.parseInt(args[0])) {
                        @Override public Object eval(String script,List<String> keys,List<String> values) {
                            super.eval(script,keys,values);
                            throw new redis.clients.jedis.exceptions.JedisConnectionException("lost response");
                        }
                    }) {
                        receipt=provider.execute(lost,key,target,preview.plan(),id,"node");
                    }
                } else receipt=provider.execute(db,key,target,preview.plan(),id,"node");
                ledger.record(preview.plan(),Path.SUBMIT,claim.claim(),receipt);
                var restarted=new WorkspaceMutationLedger(new WorkspaceWriteStore(home,"node"),"node",clock);
                if (i==3) {
                    try {
                        restarted.reconcile(plans,preview.plan(),Path.SUBMIT,id,target,scope);
                        throw new AssertionError("missing receipt incorrectly resolved");
                    } catch (IllegalArgumentException denied) {
                        check("WORKSPACE_MUTATION_INVALID".equals(denied.getMessage()));
                    }
                }
                plans.checkExecution(approved,target,scope,paths,"actor","auth",true);
                var retry=restarted.claim(approved.preview().plan(),id,Path.SUBMIT);
                check(!retry.dispatch() && retry.claim().results().equals(receipt.results()));
                check(receipt.results().getFirst().state()==(i==0 ? State.APPLIED : i==3 ? State.UNKNOWN : State.REJECTED));
                check(db.get(key).equals(List.of("新值","concurrent","原值","新值").get(i)));
                check(db.pexpireTime(key)==(i==0 || i==3 ? expiry : i==1 ? -1 : expiry+5000));
            }
            var login=new io.github.rivomesh.api.NativeSnapshotProvider.Login("redis://127.0.0.1:"+args[0]+"/0","",null,null);
            var binding=new Binding(target,login,key);
            for (var path : Path.values()) {
                var permitted=Set.of(path);
                db.set(key,"before");
                try {
                    provider.capture(binding,"bef","after");
                    throw new AssertionError("partial value accepted");
                } catch (IllegalArgumentException conflict) {
                    check("REDIS_CONDITION_CHANGED".equals(conflict.getMessage()));
                }
                var item=provider.capture(binding,"before","after");
                check("-1".equals(item.version()) && db.get(key).equals("before"));
                var preview=plans.previewReplacement(binding,"before","after",scope,permitted,clock.instant().plusSeconds(30));
                check(preview.plan().items().equals(List.of(item)));
                var approval=path==Path.SUBMIT ? plans.approve(preview,target,scope,permitted,"reviewer","auth",true) : null;
                String id=preview.plan().id();
                var store=new WorkspaceClaimStore.Local(new WorkspaceWriteStore(home,"node"));
                var ledger=new WorkspaceMutationLedger(store,"node",clock);
                var reviews=new WorkspaceMutationReviews(store,plans);
                reviews.reserve(preview,target,scope,permitted,"actor",path);
                if (path==Path.SUBMIT)
                    reviews.decide(target,id,WorkspaceMutationReviews.State.APPROVED,scope,permitted,"reviewer","auth",true);
                for (var invalid : List.of(new Binding(target,login,"other"),
                        new Binding(new Target("different","actor","v1","redis","r1","REDIS",target.handle(),"gen","string",Action.UPDATE),login,key))) {
                    try {
                        plans.execute(ledger,id,preview,approval,invalid,scope,permitted,"actor","auth",true);
                        throw new AssertionError("substituted binding accepted");
                    } catch (IllegalArgumentException denied) {
                        check(db.get(key).equals("before"));
                    }
                }
                var result=reviews.execute(ledger,id,binding,scope,permitted,"actor","auth",true);
                check(result.status()==WorkspaceMutationLedger.Status.APPLIED && db.get(key).equals("after"));
                db.set(key,"before");
                var restarted=new WorkspaceMutationLedger(new WorkspaceWriteStore(home,"node"),"node",clock);
                var restored=new WorkspaceMutationReviews(new WorkspaceClaimStore.Local(new WorkspaceWriteStore(home,"node")),plans);
                var replay=restored.execute(restarted,id,binding,scope,permitted,"actor","auth",true);
                check(!replay.dispatch() && replay.claim().equals(result.claim()) && db.get(key).equals("before"));
            }
            System.out.println("PASS reviewed and direct SPI dispatch, binding rejection and restart replay");
            System.out.println("PASS Redis approval, conditional update, TTL, conflict and restart deduplication");
        }
    }
}
