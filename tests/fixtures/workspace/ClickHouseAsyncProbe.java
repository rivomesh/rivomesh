package io.github.rivomesh.platform;

import io.github.rivomesh.api.NativeSnapshotProvider;
import io.github.rivomesh.api.WorkspaceExtension.Action;
import io.github.rivomesh.api.WorkspaceMutation;
import io.github.rivomesh.api.WorkspaceMutation.*;
import java.nio.charset.StandardCharsets;
import java.time.*;
import java.util.*;

/** Single writer in a disposable server. Never identify jobs by latest mutation on a shared table. */
public final class ClickHouseAsyncProbe implements WorkspaceMutation.Executor,WorkspaceMutation.Resolver {
    private static final Set<Action> ACTIONS=Set.of(Action.UPDATE);
    private static final String TABLE="ws_probe";
    private static final String MUTATIONS=" FROM system.mutations WHERE database='default' AND table='ws_probe'";
    private static final String CHANGE="ALTER TABLE ws_probe UPDATE amount=amount+1 WHERE id=1 SETTINGS mutations_sync=0";
    private static final String NODE="probe";
    private static final List<Item> INPUT=List.of(new Item(TABLE,"1",Map.of(),
            Map.of("delta",new Value("INTEGER","UInt64","text",Presence.VALUE,"1"))));
    private final String container;
    private ClickHouseAsyncProbe(String container) {this.container=container;}

    private String sql(String sql) throws Exception {
        var p=new ProcessBuilder("docker","exec",container,"clickhouse-client","--query",sql)
                .redirectErrorStream(true).start();
        String result=new String(p.getInputStream().readAllBytes(),StandardCharsets.UTF_8).strip();
        if(p.waitFor()!=0)throw new IllegalStateException(result);
        return result;
    }
    private static void check(boolean ok) {if(!ok)throw new AssertionError();}
    public Descriptor descriptor(){return new Descriptor("CLICKHOUSE","mutation.plan",1,View.JSON,ACTIONS,1);}
    public Value normalize(Value value){return value;}
    public Decision assess(Target target,List<Item> items){
        check(items.equals(INPUT)&&target.handle().equals(TABLE)&&target.action()==Action.UPDATE);
        return new Decision(Set.of(Path.DIRECT),Set.of(),Instant.MAX);
    }
    public Plan preview(String id,Target target,List<Item> items,Instant end){
        assess(target,items);
        return new Plan(id,target,items,Semantics.ASYNC,CHANGE,end);
    }
    public void validateBinding(Binding binding,Plan plan){
        check(binding.target().equals(plan.target())&&binding.resource().equals(TABLE)&&plan.items().equals(INPUT));
    }
    private Receipt receipt(String request,Plan plan,String job,State state){
        return new Receipt(request,plan.id(),NODE,job,List.of(new Result(TABLE,state,
                state==State.APPLIED?1L:null,state.name())),Instant.now());
    }
    public Receipt dispatch(Binding binding,Plan plan,String request,String node)throws Exception{
        validateBinding(binding,plan);
        check(node.equals(NODE)&&sql("SELECT count()"+MUTATIONS).equals("0"));
        sql(CHANGE);
        String id=sql("SELECT mutation_id"+MUTATIONS);
        check(id.matches("(?:mutation_)?[0-9]+\\.txt"));
        return receipt(request,plan,id,State.PENDING);
    }
    public Receipt resolve(String request,Plan plan,String job)throws Exception{
        check(job.matches("(?:mutation_)?[0-9]+\\.txt"));
        String done=sql("SELECT is_done"+MUTATIONS+" AND mutation_id='"+job+"'");
        State state=switch(done){
            case "0" -> State.PENDING;
            case "1" -> sql("SELECT amount FROM ws_probe WHERE id=1").equals("11") ? State.APPLIED : State.UNKNOWN;
            default -> State.UNKNOWN;
        };
        return receipt(request,plan,job,state);
    }
    private void cancellation() throws Exception {
        // Two pending jobs: cancellation must target just the selected native ID.
        sql("SYSTEM STOP MERGES ws_probe");
        sql("ALTER TABLE ws_probe UPDATE amount=901 WHERE id=1 SETTINGS mutations_sync=0");
        String id=sql("SELECT mutation_id"+MUTATIONS+" AND is_done=0");
        check(id.matches("(?:mutation_)?[0-9]+\\.txt"));
        sql("ALTER TABLE ws_probe UPDATE amount=21 WHERE id=2 SETTINGS mutations_sync=0");
        check(sql("SELECT count()"+MUTATIONS+" AND is_done=0").equals("2"));
        sql("KILL MUTATION WHERE database='default' AND table='ws_probe' AND mutation_id='"+id+"'");
        check(sql("SELECT count()"+MUTATIONS+" AND is_done=0").equals("1"));
        sql("SYSTEM START MERGES ws_probe");
        for(int i=0;i<40&&!sql("SELECT count()"+MUTATIONS+" AND is_done=0").equals("0");i++)
            Thread.sleep(150);
        check(sql("SELECT amount FROM ws_probe ORDER BY id").equals("11\n21"));
    }

    private void replacements() throws Exception {
        check(sql("SELECT engine FROM system.databases WHERE name='default'").equals("Atomic"));
        String ddl=" (bucket UInt8,id UInt64,amount UInt64) ENGINE=MergeTree PARTITION BY bucket ORDER BY id";
        sql("CREATE TABLE ws_live"+ddl);
        sql("CREATE TABLE ws_stage"+ddl);
        sql("INSERT INTO ws_live VALUES (1,1,10),(2,2,20)");
        sql("INSERT INTO ws_stage VALUES (1,3,30),(1,4,40),(2,5,50)");
        String live="SELECT id,amount FROM ws_live ORDER BY id";
        String stage="SELECT id,amount FROM ws_stage ORDER BY id";
        String partial="2\t20\n3\t30\n4\t40", full="3\t30\n4\t40\n5\t50";
        String identity="SELECT uuid FROM system.tables WHERE database='default' AND name='ws_live'";
        String original=sql(identity);
        sql("ALTER TABLE ws_live REPLACE PARTITION 1 FROM ws_stage");
        check(sql(live).equals(partial) && sql(stage).equals(full) && sql(identity).equals(original));
        sql("EXCHANGE TABLES ws_live AND ws_stage");
        check(sql(live).equals(full) && sql(stage).equals(partial) && !sql(identity).equals(original));
        // A second exchange would undo the operation. Confirm by identity before explicit rollback.
        sql("EXCHANGE TABLES ws_live AND ws_stage");
        check(sql(identity).equals(original) && sql(live).equals(partial));
    }

    public static void main(String[] args)throws Exception{
        var provider=new ClickHouseAsyncProbe(args[0]);
        provider.sql("CREATE TABLE ws_probe (id UInt64, amount UInt64) ENGINE=MergeTree ORDER BY id");
        provider.sql("INSERT INTO ws_probe VALUES (1,10),(2,20)");
        provider.sql("SYSTEM STOP MERGES ws_probe");
        var clock=Clock.systemUTC();
        var plans=new WorkspaceMutationPlans(WorkspaceExtensions.index(List.of(provider)),clock);
        var a=ACTIONS;
        var scope=new WorkspaceExtensions.Scope(a,a,a,a,a,a,a);
        var target=new Target("tenant","actor","rev","isolated","1","CLICKHOUSE",TABLE,"gen","schema",Action.UPDATE);
        var binding=new Binding(target,new NativeSnapshotProvider.Login("local","","",null),TABLE);
        var paths=Set.of(Path.DIRECT);
        var preview=plans.preview(target,INPUT,scope,paths,clock.instant().plusSeconds(120));
        check(provider.sql("SELECT count()"+MUTATIONS).equals("0"));
        var home=java.nio.file.Path.of(args[1]);
        var ledger=new WorkspaceMutationLedger(new WorkspaceWriteStore(home,NODE),NODE,clock);
        String id=preview.plan().id();
        var accepted=plans.execute(ledger,id,preview,null,binding,scope,paths,"actor",null,false);
        check(accepted.status()==WorkspaceMutationLedger.Status.PENDING);
        ledger=new WorkspaceMutationLedger(new WorkspaceWriteStore(home,NODE),NODE,clock);
        check(!plans.execute(ledger,id,preview,null,binding,scope,paths,"actor",null,false).dispatch());
        check(ledger.reconcile(plans,preview.plan(),Path.DIRECT,id,target,scope).status()==WorkspaceMutationLedger.Status.PENDING);
        // Remove the original table from the lookup scope temporarily. No replacement job is safe.
        provider.sql("RENAME TABLE ws_probe TO ws_offline");
        var unknown=ledger.reconcile(plans,preview.plan(),Path.DIRECT,id,target,scope);
        check(unknown.status()==WorkspaceMutationLedger.Status.UNKNOWN);
        check(accepted.claim().nativeId().equals(unknown.claim().nativeId()));
        check(!plans.execute(ledger,id,preview,null,binding,scope,paths,"actor",null,false).dispatch());
        provider.sql("RENAME TABLE ws_offline TO ws_probe");
        provider.sql("SYSTEM START MERGES ws_probe");
        var observed=accepted;
        for(int i=0;i<80&&observed.status()==WorkspaceMutationLedger.Status.PENDING;i++){
            Thread.sleep(250);
            observed=ledger.reconcile(plans,preview.plan(),Path.DIRECT,id,target,scope);
        }
        check(observed.status()==WorkspaceMutationLedger.Status.APPLIED);
        check(provider.sql("SELECT amount FROM ws_probe ORDER BY id").equals("11\n20"));
        check(provider.sql("SELECT count()"+MUTATIONS).equals("1"));
        check(accepted.claim().nativeId().equals(observed.claim().nativeId()));
        provider.cancellation();
        provider.replacements();
        System.out.println("PASS targeted cancellation, partition replacement and batch exchange with rollback");
        System.out.println("PASS ClickHouse "+provider.sql("SELECT version()")+" pending, restart, applied, missing evidence and no replay");
    }
}
