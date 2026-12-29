package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import io.github.rivomesh.api.WorkspaceExtension.*;
import java.nio.file.Path;
import java.sql.Types;
import java.time.Clock;
import java.util.*;

public class BatchLedgerProbe {
    private static com.fasterxml.jackson.databind.JsonNode route(WorkspaceWrites ledger, WorkspaceResultReferences.Scope scope,
            WorkspaceWriteRequest.Kind kind, Object input, String key, AccessControl.Principal actor) throws Exception {
        var request = WorkspaceGridProtocol.request(kind,scope,Model.JSON.valueToTree(input),key);
        var copy = Model.JSON.readValue(Model.JSON.writeValueAsBytes(request), WorkspaceWriteRequest.class);
        return copy.run(ledger,"grid",actor,()->{});
    }

    private static AccessControl.Principal member(String id,String tenant,AccountGrants.Permission permission) {
        var scope=new TenantDirectory.SessionScope(tenant,TenantDirectory.Login.TOKEN,"rev-"+id);
        var grants=new AccountGrants.Effective(List.of(new AccountGrants.Grant(permission,
                AccountGrants.Scope.SELECTED,List.of("grid"))));
        var user=new AccessControl.Principal(id,PlatformConfig.Role.MEMBER,null,"v1",null,grants,id,null,id,true,scope);
        return new AccessControl.Principal(user,AccountGrants.ResourceScope.EMPTY,scope,grants);
    }

    private static Origin describe(String port, String database, Properties credentials) throws Exception {
        String sql = "SELECT id,note FROM business.grid_test";
        try (var db=java.sql.DriverManager.getConnection("jdbc:postgresql://localhost:"+port+"/"+database+"?sslmode=verify-full",credentials);
             var query=db.createStatement(); var rows=query.executeQuery(sql)) {
            var origin=WorkspaceExtensions.local().lineage("POSTGRESQL").inspect(db,rows.getMetaData(),sql);
            if (origin.identity()==null) throw new AssertionError("Missing physical table binding "+origin.denial());
            return origin;
        }
    }

    public static void main(String[] args) throws Exception {
        Path home = Path.of(args[0]);
        var alice = new AccessControl.Principal("alice",PlatformConfig.Role.ADMIN,null,"v1");
        var bob = new AccessControl.Principal("bob",PlatformConfig.Role.ADMIN,null,"v1");
        var events = new ArrayList<WorkspaceWrites.AuditEvent>();
        var actors = new HashMap<>(Map.of("alice",alice,"bob",bob));
        try (var registry = new ConnectionRegistry(home,null,null,()->{})) {
            var saved = registry.save(null,Model.JSON.valueToTree(Map.of("id","grid","name","grid","product","POSTGRESQL",
                    "endpoint","jdbc:postgresql://localhost:"+Integer.parseInt(args[1])+"/postgres","username","grid_writer",
                    "credential",System.getenv("RM_GRID_SECRET"),"roles",Map.of("SINK",Map.of()))));
            String rev = saved.get("revision").toString();
            java.util.function.Supplier<WorkspaceWrites> ledger = () -> new WorkspaceWrites(home.resolve("ledger"),
                    "local",Path.of(args[2]),null,registry,(a,b,c)->{},proof->{
                        var actor=actors.get(proof.id());
                        if(actor==null)throw new SecurityException();
                        return actor;
                    },events::add);
            var writes = ledger.get();
            var time = new Clock() {
                long offset;
                public java.time.ZoneId getZone(){return java.time.ZoneOffset.UTC;}
                public Clock withZone(java.time.ZoneId zone){return Clock.offset(Clock.system(zone),java.time.Duration.ofMillis(offset));}
                public java.time.Instant instant(){return java.time.Instant.now().plusMillis(offset);}
            };
            var refs = new WorkspaceResultReferences(time);
            var scope = new WorkspaceResultReferences.Scope("@platform","alice","session","grid","postgres",rev,"v1");
            var provider = WorkspaceExtensions.local().planner("POSTGRESQL");
            var second = new WorkspaceResultReferences.Scope("@platform","alice","session","grid","grid_other",rev,"v1");

            var properties = new Properties();
            properties.setProperty("user","grid_writer");
            properties.setProperty("password",System.getenv("RM_GRID_SECRET"));
            properties.setProperty("sslrootcert",args[2]);
            var origin = describe(args[1],"postgres",properties);
            var otherOrigin = describe(args[1],"grid_other",properties);
            try(var db=java.sql.DriverManager.getConnection("jdbc:postgresql://localhost:"+Integer.parseInt(args[1])
                    +"/grid_other?sslmode=verify-full",properties);var query=db.createStatement()){
                db.setReadOnly(true);
                try(var rows=query.executeQuery("SELECT id,note FROM business.grid_test")){
                    if(!rows.next() || rows.getLong(1)!=1 || !"other".equals(rows.getString(2)))throw new AssertionError();
                    var original=new WorkspaceGridProtocol.Rows(otherOrigin,List.of(List.of(new Value(0,"1"),new Value(1,rows.getString(2)))));
                    var snapshot=Model.JSON.treeToValue(route(writes,second,WorkspaceWriteRequest.Kind.GRID_BIND,
                            original,null,alice),WorkspaceResultReferences.Ticket.class);
                    var update=Model.JSON.readTree("""
                            {"role":"SINK","database":"grid_other","revision":"%s","result":"%s","changes":[
                              {"action":"UPDATE","row":"%s","fields":[{"ordinal":1,"value":"approved"}]}]}
                            """.formatted(rev,snapshot.result(),snapshot.rows().getFirst()));
                    try {
                        route(writes,second,WorkspaceWriteRequest.Kind.GRID_PREVIEW,update,null,bob);
                        throw new AssertionError("foreign actor accepted");
                    } catch(SecurityException expected) {}
                    var blocked=Model.JSON.treeToValue(route(writes,second,WorkspaceWriteRequest.Kind.GRID_PREVIEW,
                            update,null,alice),WorkspaceResultReferences.Plan.class);
                    if(!blocked.availableActions().isEmpty())throw new AssertionError("cross-database write offered");
                    for(String action:List.of("SUBMIT","DIRECT")){
                        var attempt=Model.JSON.createObjectNode().put("planId",blocked.planId()).put("version",blocked.version())
                                .put("action",action).put("reason","test");
                        try{
                            route(writes,second,WorkspaceWriteRequest.Kind.GRID_SUBMIT,attempt,"cross_db_test",alice);
                            throw new AssertionError("cross-database submission");
                        }catch(IllegalArgumentException expectedFailure){}
                    }
                    var rights = new WorkspaceDatabaseGrant.Rights(Set.of("alice"),Set.of("bob"),Set.of());
                    for (int cycle=0;cycle<3;cycle++) {
                        String grant = writes.configureDatabase("grid",rev,"grid_other",
                                null,rights,alice,()->{});
                        var plan=Model.JSON.treeToValue(route(writes,second,WorkspaceWriteRequest.Kind.GRID_PREVIEW,
                                update,null,alice),WorkspaceResultReferences.Plan.class);
                        if(!List.copyOf(plan.availableActions()).equals(List.of("SUBMIT")))throw new AssertionError("rights");
                        var request=Model.JSON.createObjectNode().put("planId",plan.planId()).put("version",plan.version())
                                .put("action","SUBMIT").put("reason","explicit database grant");
                        var receipt=route(writes,second,WorkspaceWriteRequest.Kind.GRID_SUBMIT,request,"other_db_"+cycle,alice);
                        var intent=writes.intent("grid",receipt.path("id").asText(),alice);
                        if(!receipt.equals(route(writes,second,WorkspaceWriteRequest.Kind.GRID_SUBMIT,request,
                                "other_db_"+cycle,alice))) throw new AssertionError("retry changed receipt");
                        var approve=Model.JSON.valueToTree(Map.of("expectedVersion",intent.version(),"action","APPROVE"));
                        var approved=writes.decide("grid",intent.id(),approve,bob,()->{});
                        var execute=Model.JSON.valueToTree(Map.of("expectedVersion",approved.version(),"action","EXECUTE"));
                        if(cycle<2){
                            writes.configureDatabase("grid",rev,"grid_other",grant,null,alice,()->{});
                            if(cycle==1) grant=writes.configureDatabase("grid",rev,"grid_other",
                                    null,rights,alice,()->{});
                            try {
                                writes.decide("grid",intent.id(),execute,alice,()->{});
                                throw new AssertionError("revoked grant executed");
                            } catch(TaskService.Conflict expected) {}
                            if(cycle==1) writes.configureDatabase("grid",rev,"grid_other",
                                    grant,null,alice,()->{});
                        } else {
                            writes.decide("grid",intent.id(),execute,alice,()->{});
                        }
                    }
                }
            }
            for (String mode : List.of("SUBMIT","DIRECT","CONFLICT","CONSTRAINT")) {
                boolean review=mode.equals("SUBMIT");
                boolean conflict=mode.equals("CONFLICT"),constraint=mode.equals("CONSTRAINT");
                String from=review?"before":conflict?"direct":constraint?"concurrent":"approved";
                var ticket=refs.issue(scope,origin,List.of(List.of(new Value(0,"1"),new Value(1,from)),
                        List.of(new Value(0,review?"2":conflict?"4":"3"),new Value(1,from))));
                var payload=Model.JSON.readTree("""
                        {"role":"SINK","database":"postgres","revision":"%s","result":"%s","changes":[
                          {"action":"INSERT","temporaryId":"new-1","fields":[{"ordinal":0,"value":"%s"},{"ordinal":1,"value":"%s"}]},
                          {"action":"UPDATE","row":"%s","fields":[{"ordinal":1,"value":"%s"}]},
                          {"action":"DELETE","row":"%s","fields":[]}]}
                        """.formatted(rev,ticket.result(),review?"3":conflict?"5":"4",review?"approved":"direct",
                        ticket.rows().get(0),review?"approved":"direct",ticket.rows().get(1)));
                var preview = refs.preview(scope,provider,payload);
                var disabled = writes.authorizePlan(refs,scope,ticket.result(),preview,alice,false,()->{});
                if (!disabled.availableActions().isEmpty()) throw new AssertionError("mixed nodes");
                var plan = writes.authorizePlan(refs,scope,ticket.result(),preview,alice,true,()->{});
                if(!plan.availableActions().equals(List.of("DIRECT","SUBMIT")))throw new AssertionError("routes");
                if(conflict) {
                    String jdbc="jdbc:postgresql://localhost:"+Integer.parseInt(args[1])+"/postgres?sslmode=verify-full";
                    var login=new Properties();
                    login.setProperty("user","grid_writer");
                    login.setProperty("password",System.getenv("RM_GRID_SECRET"));
                    login.setProperty("sslrootcert",args[2]);
                    try(var external=java.sql.DriverManager.getConnection(jdbc,login);var sql=external.createStatement()){
                        if(sql.executeUpdate("UPDATE business.grid_test SET note='concurrent' WHERE id=1")!=1)
                            throw new AssertionError("external change");
                    }
                }
                var path=review?WorkspacePlanAdmission.Path.SUBMIT:WorkspacePlanAdmission.Path.DIRECT;
                String request = "request_"+mode;
                try {
                    writes.admitPlan(refs,scope,ticket.result(),plan.planId(),plan.version(),"rebound",
                            path,"isolated test",request,alice,()->{});
                    throw new AssertionError("wrong binding revision");
                } catch(TaskService.Conflict expectedFailure){
                    if(!"WORKSPACE_WRITE_INTENT_CHANGED".equals(expectedFailure.getMessage()))throw expectedFailure;
                }
                var submission=Model.JSON.createObjectNode().put("planId",plan.planId()).put("version",plan.version())
                        .put("action",path.name()).put("reason","isolated test");
                var intent=writes.submitPlan(refs,scope,submission,request,alice,()->{});
                writes=ledger.get();
                var repeat=writes.admitPlan(refs,scope,ticket.result(),plan.planId(),plan.version(),rev,
                        path,"isolated test",request,alice,()->{});
                if (!intent.id().equals(repeat.id())) throw new AssertionError("duplicate");
                try {
                    writes.admitPlan(refs,scope,ticket.result(),plan.planId(),plan.version(),rev,
                            path,"modified reason",request,alice,()->{});
                    throw new AssertionError("altered reason");
                } catch(TaskService.Conflict expectedFailure){
                    if(!"REQUEST_ID_REUSED".equals(expectedFailure.getMessage()))throw expectedFailure;
                }
                if(repeat.plan()==null || !repeat.plan().reason().equals("isolated test")
                        || !repeat.plan().planId().equals(plan.planId()) || repeat.plan().version()!=plan.version()
                        || !repeat.plan().database().equals("postgres"))throw new AssertionError("missing plan evidence");
                if(review){
                    var approve=Model.JSON.valueToTree(Map.of("expectedVersion",intent.version(),"action","APPROVE"));
                    try {
                        writes.decide("grid",intent.id(),approve,alice,()->{});
                        throw new AssertionError("self approval");
                    } catch(SecurityException | TaskService.Conflict expected) {}
                    String planIntentId=intent.id();
                    if(writes.notifications(bob).stream().noneMatch(n->n.id().equals(planIntentId)))
                        throw new AssertionError("missing approval notice");
                    var accepted=writes.decide("grid",intent.id(),approve,bob,()->{});
                    if (!accepted.plan().equals(repeat.plan()))throw new AssertionError("approval lost plan");
                    refs.revoke(scope);
                    var execute=Model.JSON.valueToTree(Map.of("expectedVersion",accepted.version(),"action","EXECUTE"));
                    try {
                        writes.decide("grid",intent.id(),execute,bob,()->{});
                        throw new AssertionError("substitute execution");
                    } catch(SecurityException | TaskService.Conflict expected) {}
                    actors.remove("bob");
                    try {
                        writes.decide("grid",intent.id(),execute,alice,()->{});
                        throw new AssertionError("revoked approval");
                    } catch(SecurityException | TaskService.Conflict expected) {}
                    actors.put("bob",bob);
                    intent=writes.decide("grid",intent.id(),execute,alice,()->{});
                }
                if(mode.equals("DIRECT")) {
                    String jdbc="jdbc:postgresql://localhost:"+Integer.parseInt(args[1])+"/postgres?sslmode=verify-full";
                    var login=new Properties();
                    login.setProperty("user","grid_writer");
                    login.setProperty("password",System.getenv("RM_GRID_SECRET"));
                    login.setProperty("sslrootcert",args[2]);
                    try(var external=java.sql.DriverManager.getConnection(jdbc,login);var sql=external.createStatement()){
                        external.setReadOnly(true);
                        sql.execute("SET statement_timeout = 50");
                        try {
                            sql.executeQuery("SELECT note,pg_sleep(1) FROM business.grid_test WHERE id=1");
                            throw new AssertionError("readback should time out");
                        } catch(java.sql.SQLException failure) {
                            if(!"57014".equals(failure.getSQLState()))throw failure;
                        }
                        int before=events.size();
                        var receipt=ledger.get().intent("grid",intent.id(),alice);
                        if(receipt.state()!=WorkspaceWrites.State.COMMITTED || receipt.version()!=intent.version()
                                || events.size()!=before)throw new AssertionError("receipt changed after read failure");
                        sql.execute("RESET statement_timeout");
                        try(var result=sql.executeQuery("SELECT note FROM business.grid_test WHERE id=1")){
                            if(!result.next() || !"direct".equals(result.getString(1)))throw new AssertionError("read retry");
                        }
                    }
                }
                if(constraint){
                    time.offset=300001;
                    try {
                        writes.admitPlan(refs,scope,ticket.result(),plan.planId(),plan.version(),rev,
                                path,"isolated test","expired_request",alice,()->{});
                        throw new AssertionError("expired plan");
                    } catch(IllegalArgumentException expectedFailure){
                        if(!"WORKSPACE_RESULT_INVALID".equals(expectedFailure.getMessage()))throw expectedFailure;
                    }
                }
                var expected=conflict||constraint?WorkspaceWrites.State.ROLLED_BACK:WorkspaceWrites.State.COMMITTED;
                if (intent.state()!=expected) throw new AssertionError(mode+" "+intent.state()+" "+intent.code());
                String correlation=intent.id();
                var finalEvents=events.stream().filter(e->correlation.equals(e.correlation())
                        && e.stage()==WorkspaceWrites.Stage.FINISHED
                        && (e.action()==WorkspaceWrites.Action.EXECUTE || e.action()==WorkspaceWrites.Action.EXECUTE_DIRECT)).toList();
                if(finalEvents.size()!=1 || !expected.name().equals(finalEvents.getFirst().sql().outcome())
                        || !java.util.Objects.equals(intent.code(),finalEvents.getFirst().code()))
                    throw new AssertionError(mode+" audit does not match receipt");
            }
            var snapshot=writes.gridResults.issue(scope,origin,List.of(List.of(new Value(0,"4"),new Value(1,"direct"))));
            var update=Model.JSON.readTree("""
                    {"role":"SINK","database":"postgres","revision":"%s","result":"%s","changes":[
                      {"action":"UPDATE","row":"%s","fields":[{"ordinal":1,"value":"must not commit"}]}]}
                    """.formatted(rev,snapshot.result(),snapshot.rows().getFirst()));
            var draft=route(writes,scope,WorkspaceWriteRequest.Kind.GRID_PREVIEW,update,null,alice);
            var submitted=route(writes,scope,WorkspaceWriteRequest.Kind.GRID_SUBMIT,Map.of(
                    "planId",draft.get("planId"),"version",draft.get("version"),"action","SUBMIT","reason","rebind"),
                    "grid_rebind_001",alice);
            var id=submitted.path("id").asText();
            if (System.getenv("RM_LEGACY_PASSWORD")!=null) {
                // Reconstruct the sealed pre-identity wire format only in this disposable store.
                var store=new WorkspaceWriteStore(home.resolve("ledger"),"local");
                var record=store.read("intent-grid!"+id,com.fasterxml.jackson.databind.node.ObjectNode.class);
                String oldId=UUID.randomUUID().toString();
                record.put("id",oldId);
                var evidence=(com.fasterxml.jackson.databind.node.ObjectNode)record.get("plan");
                evidence.remove("identity");
                evidence.put("planId",UUID.randomUUID().toString());
                for (var row : List.of(record.get("change"),record.at("/rows/0"))) {
                    ((com.fasterxml.jackson.databind.node.ObjectNode)row).put("key",1);
                    ((com.fasterxml.jackson.databind.node.ObjectNode)row.get("expected")).put("note","concurrent");
                    ((com.fasterxml.jackson.databind.node.ObjectNode)row.get("values")).put("note","legacy");
                }
                String oldKey="intent-grid!"+oldId;
                var review=Model.JSON.valueToTree(Map.of("action","APPROVE","expectedVersion",record.get("version")));
                store.put(oldKey,record);
                try {
                    ledger.get().decide("grid",oldId,review,bob,()->{});
                    throw new AssertionError("legacy approval without original profile");
                } catch(TaskService.Conflict expected) { }
                var input=Model.JSON.createObjectNode();
                input.put("expectedRevision",rev).putNull("expectedProfileRevision").put("login","legacy_writer")
                        .put("credential",System.getenv("RM_LEGACY_PASSWORD")).put("maxRows",4);
                input.putObject("table").put("schema","business").put("table","grid_test").put("key","id")
                        .put("keyType","BIGINT").putObject("fields").put("note","TEXT");
                var profile=writes.provision("grid",input,alice,false,()->{});
                try {
                    ledger.get().decide("grid",oldId,review,bob,()->{});
                    throw new AssertionError("legacy approval silently rebound");
                } catch(TaskService.Conflict expected) { }
                record.put("profileRevision",profile.profileRevision());
                store.put(oldKey,record);
                var oldApproval=ledger.get().decide("grid",oldId,review,bob,()->{});
                var run=Model.JSON.valueToTree(Map.of("action","EXECUTE","expectedVersion",oldApproval.version()));
                var receipt=ledger.get().decide("grid",oldId,run,alice,()->{});
                if (!receipt.state().name().equals("COMMITTED")) throw new AssertionError(receipt.code());
                System.out.println("PASS legacy sealed request, missing and changed profiles, restart and approval");
            }
            var approved=writes.decide("grid",id,Model.JSON.valueToTree(Map.of("action","APPROVE",
                    "expectedVersion",submitted.path("version").asLong())),bob,()->{});
            var submitter=member("submitter","north",AccountGrants.Permission.WORKSPACE_WRITE_SUBMIT);
            var approver=member("approver","north",AccountGrants.Permission.WORKSPACE_WRITE_APPROVE);
            var outsider=member("outsider","south",AccountGrants.Permission.WORKSPACE_WRITE_APPROVE);
            var reader=member("reader","north",AccountGrants.Permission.WORKSPACE_READ);
            for(var user:List.of(submitter,approver,outsider,reader))actors.put(user.id,user);
            var north=new WorkspaceResultReferences.Scope("north","submitter","s","grid","postgres",rev,"auth");
            var originals=new WorkspaceGridProtocol.Rows(origin,List.of(List.of(new Value(0,"4"),new Value(1,"direct"))));
            for(var user:List.of(approver,reader)){
                var own=new WorkspaceResultReferences.Scope("north",user.id,"s","grid","postgres",rev,"auth");
                try{
                    route(writes,own,WorkspaceWriteRequest.Kind.GRID_BIND,originals,null,user);
                    throw new AssertionError("non-writer snapshot");
                }catch(SecurityException expected){}
            }
            var readProfile=new NativeQueryProfile(NativeQueryProfile.provider("POSTGRESQL"),"postgres","grid_writer",
                    Map.of(new BoundedSelect.Table("business","grid_test"),Map.of(
                            "id",new BoundedSelect.Column(BoundedSelect.Type.BIGINT,false),
                            "note",new BoundedSelect.Column(BoundedSelect.Type.TEXT,false))),
                    ()->java.sql.DriverManager.getConnection("jdbc:postgresql://localhost:"+Integer.parseInt(args[1])
                            +"/postgres?sslmode=verify-full",properties),true);
            ConnectionQuery.Result read;
            try(var engine=new ConnectionQuery((key,action)->true,key->readProfile,event->{})){
                var key=new ConnectionQuery.Scope("submitter",PlatformConfig.Role.MEMBER,"grid",rev,"local",rev);
                String select="SELECT id,note FROM business.grid_test";
                var lineage=WorkspaceExtensions.local().lineage("POSTGRESQL");
                if(engine.execute(key,UUID.randomUUID(),select,List.of(),10).origin()!=null)
                    throw new AssertionError("implicit edit metadata");
                var shortRead=engine.execute(key,UUID.randomUUID(),select,List.of(),1,()->{},null,null,null,lineage);
                if(!shortRead.truncated()||shortRead.origin()!=null)throw new AssertionError("partial result");
                read=engine.execute(key,UUID.randomUUID(),select,List.of(),10,()->{},null,null,null,lineage);
                if(read.origin()==null || read.rows().size()!=2)throw new AssertionError("bounded lineage");
            }
            var tenantLedger=writes;
            var bound=refs.bind(read,rows->Model.JSON.treeToValue(
                    route(tenantLedger,north,WorkspaceWriteRequest.Kind.GRID_BIND,rows,null,submitter),
                    WorkspaceResultReferences.Ticket.class));
            var ticket=Model.JSON.valueToTree(bound);
            int rowIndex=read.rows().indexOf(List.of("4","direct"));
            if(rowIndex<0)throw new AssertionError("missing original");
            var edit=update.deepCopy();
            ((com.fasterxml.jackson.databind.node.ObjectNode)edit).put("role","QUERY").set("result",ticket.get("result"));
            ((com.fasterxml.jackson.databind.node.ObjectNode)edit.at("/changes/0")).set("row",ticket.at("/rows/"+rowIndex));
            var preview=route(writes,north,WorkspaceWriteRequest.Kind.GRID_PREVIEW,edit,null,submitter);
            if(!preview.path("availableActions").toString().equals("[\"SUBMIT\"]"))throw new AssertionError("tenant grant");
            var proposal=route(writes,north,WorkspaceWriteRequest.Kind.GRID_SUBMIT,Map.of("planId",preview.get("planId"),
                    "version",preview.get("version"),"action","SUBMIT","reason","tenant"),"tenant_submit_01",submitter);
            String tenantId=proposal.path("id").asText();
            var restarted=ledger.get();
            if(restarted.notifications(outsider).stream().anyMatch(n->n.id().equals(tenantId)))
                throw new AssertionError("foreign notice after restart");
            if(restarted.page("grid","",50,WorkspaceWrites.History.ALL,outsider).intents().stream()
                    .anyMatch(item->item.id().equals(tenantId)))throw new AssertionError("foreign history");
            if(writes.notifications(outsider).stream().anyMatch(n->n.id().equals(tenantId)))throw new AssertionError("foreign notice");
            if(writes.notifications(approver).stream().noneMatch(n->n.id().equals(tenantId)))throw new AssertionError("missing notice");
            try {
                writes.intent("grid",tenantId,outsider);
                throw new AssertionError("foreign intent");
            }catch(NoSuchElementException expected){}
            writes.decide("grid",tenantId,Model.JSON.valueToTree(Map.of("action","APPROVE",
                    "expectedVersion",proposal.path("version").asLong())),approver,()->{});
            var replacement=registry.save("grid",Model.JSON.valueToTree(Map.of("expectedRevision",rev,"name","grid",
                    "endpoint","jdbc:postgresql://localhost:"+Integer.parseInt(args[1])+"/grid_other","username","grid_reader",
                    "credential",UUID.randomUUID().toString(),"roles",Map.of("SINK",Map.of()))));
            if(rev.equals(replacement.get("revision")))throw new AssertionError("unchanged revision");
            try {
                writes.decide("grid",id,Model.JSON.valueToTree(Map.of("action","EXECUTE","expectedVersion",approved.version())),
                        alice,()->{});
                throw new AssertionError("executed after rebind");
            }catch(TaskService.Conflict expected){
                if(!expected.getMessage().contains("CHANGED"))throw expected;
            }
            if(events.stream().noneMatch(e->e.plannedRows()!=null&&e.plannedRows()==3))throw new AssertionError("audit");
        }
    }
}
