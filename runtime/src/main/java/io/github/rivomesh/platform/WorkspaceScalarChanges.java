package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.WorkspaceMutation.*;
import java.time.Clock;
import java.io.IOException;
import java.time.Instant;
import java.util.*;
import static io.github.rivomesh.platform.AccountGrants.Permission.WORKSPACE_WRITE_APPROVE;

/** Short lived interactive sessions. Never retain a database login or accept a client plan. */
final class WorkspaceScalarChanges {
    private static final class Session {
        final WorkspaceMutationPlans.Preview preview;
        final AccessControl.Principal applicant;
        final String resource;
        AccessControl.Principal reviewer;
        volatile String state="PREVIEW";
        Session(WorkspaceMutationPlans.Preview preview,AccessControl.Principal applicant,String resource) {
            this.preview=preview;
            this.applicant=applicant;
            this.resource=resource;
        }
    }
    // Encrypted locator only. Authority, decision and outcome are reloaded independently.
    private record Locator(String id,Target target,String resource,String expiry,String created,
                           TenantDirectory.SessionScope applicant,TenantDirectory.SessionScope reviewer) {
        @Override public String toString() { return "Locator[redacted]"; }
    }
    private static final String PREFIX="scalar-session-";
    private final WorkspaceWriteStore index;
    private final ReplicatedWorkspacePreviews shared;
    private boolean restored;
    private final Map<String,Session> sessions=new LinkedHashMap<>();
    private final WorkspaceMutationLedger ledger;
    private final WorkspaceMutationReviews reviews;
    private final TaskService tasks;
    private final ConnectionRegistry connections;
    private final String node;
    private final Clock clock=Clock.systemUTC();

    WorkspaceScalarChanges(WorkspaceClaimStore.Local store,String node,TaskService tasks,ConnectionRegistry connections) {
        this(store,null,node,tasks,connections);
    }

    WorkspaceScalarChanges(WorkspaceClaimStore store,ReplicatedWorkspacePreviews shared,String node,TaskService tasks,ConnectionRegistry connections) {
        index=store instanceof WorkspaceClaimStore.Local local?local.store():null;
        this.shared=shared;
        this.node=node;
        this.tasks=tasks;
        this.connections=connections;
        ledger=new WorkspaceMutationLedger(store,node,clock);
        reviews=new WorkspaceMutationReviews(store,new WorkspaceMutationPlans(WorkspaceExtensions.local(),clock));
    }

    private void saveLocator(Session session,AccessControl.Principal reviewer) throws IOException {
        if(shared!=null)return;
        var plan=session.preview.plan();
        index.put(PREFIX+plan.id(),new Locator(plan.id(),plan.target(),session.resource,
                plan.expiresAt().toString(),clock.instant().toString(),session.applicant.writeScope,
                reviewer==null?null:reviewer.writeScope));
    }

    private void restore() throws IOException {
        var pending=new ArrayList<Locator>();
        for (String key:index.list(PREFIX,PREFIX)) {
            var ref=index.read(key,Locator.class);
            if (ref==null || !(PREFIX+ref.id()).equals(key)) continue;
            if (!clock.instant().isBefore(Instant.parse(ref.expiry()))) index.delete(key);
            else pending.add(ref);
        }
        pending.sort(Comparator.comparing(ref->Instant.parse(ref.created())));
        for (var ref:pending) {
            try {
                var proposal=reviews.read(ref.target(),ref.id());
                var target=proposal.target();
                if (!proposal.expiresAt().equals(ref.expiry()) || !WorkspaceExtensions.local()
                        .changeResourceHandle(target.product(),ref.resource()).equals(target.handle())) continue;
                var applicant=tasks.restoreWorkspaceParticipant(target.actor(),target.authorizationRevision(),ref.applicant());
                if (!tenant(applicant).equals(target.tenant())) continue;
                var session=new Session(proposal.stored(),applicant,ref.resource());
                if (proposal.state()==WorkspaceMutationReviews.State.APPROVED) {
                    session.reviewer=tasks.restoreWorkspaceParticipant(proposal.reviewer(),proposal.reviewerRevision(),ref.reviewer());
                    if (!tenant(session.reviewer).equals(target.tenant())) continue;
                }
                boolean direct=proposal.state()==WorkspaceMutationReviews.State.DIRECT;
                var status=ledger.recordedStatus(session.preview.plan(),direct?Path.DIRECT:Path.SUBMIT);
                // Reading a locator never dispatches an operation, even for an interrupted direct request.
                session.state=status==WorkspaceMutationLedger.Status.IN_FLIGHT ? "UNKNOWN"
                        : status!=null ? status.name() : direct ? "UNKNOWN" : proposal.state().name();
                sessions.put(ref.id(),session);
            } catch (SecurityException | TaskService.Conflict stale) {
                // Missing decision or expired authorization. Never infer approval from the locator.
            }
        }
        restored=true;
    }

    private synchronized List<Session> live() throws IOException {
        if (!restored) restore();
        var now=clock.instant();
        var entries=sessions.entrySet().iterator();
        while (entries.hasNext()) {
            var entry=entries.next();
            if (!now.isBefore(entry.getValue().preview.plan().expiresAt())) {
                index.delete(PREFIX+entry.getKey());
                entries.remove();
            }
        }
        return List.copyOf(sessions.values());
    }

    synchronized void remember(WorkspaceMutationPlans.Preview preview,AccessControl.Principal actor,String key) throws IOException {
        if(shared!=null){
            shared.remember(preview,key,actor.writeScope);
            return;
        }
        live();
        if (sessions.size()>=512 || sessions.values().stream().filter(s->s.applicant.id.equals(actor.id)).count()>=64)
            throw new TaskService.Conflict("WORKSPACE_WRITE_LIMIT");
        sessions.put(preview.plan().id(),new Session(preview,actor,key));
    }

    private static SecurityException denied() { return new SecurityException("FORBIDDEN"); }
    private static String tenant(AccessControl.Principal principal) {
        return principal.writeScope==null ? WorkspaceReadAccess.PLATFORM : principal.writeScope.tenant();
    }
    private AccessControl.Principal current(AccessControl.Principal principal,String id) throws Exception {
        var fresh=tasks.currentPrincipal(principal);
        if (!fresh.node(node) || !tenant(fresh).equals(tenant(principal))
                || !Objects.equals(principal.authorizationRevision,fresh.authorizationRevision)) throw denied();
        var scope=fresh.writeScope;
        if (scope!=null) connections.requireWriteTrust(id,tasks.tenantResourceConnections(fresh,scope.login(),scope.tenant(),scope.revision()));
        return fresh;
    }
    private static boolean approves(AccessControl.Principal actor,String id) {
        return WorkspaceWrites.canWriteSql(actor,id,WORKSPACE_WRITE_APPROVE);
    }
    private ConnectionRegistry.Definition verify(Session session) throws Exception {
        var target=session.preview.plan().target();
        var row=connections.jdbcBinding(target.connection(),target.connectionRevision());
        if (row.archivedAt()!=null || !WorkspaceReadAccess.CHANGES.contains(target.schemaRevision())
                || !WorkspaceReadAccess.operations(row).contains(target.schemaRevision())
                || !target.generation().equals(WorkspaceReadAccess.version(row,target.tenant()))
                || !target.product().equals(row.product())) throw denied();
        return row;
    }

    private List<Session> visibleSessions(String tenant,String id,String ticket)throws IOException{
        if(shared==null)return live();
        var results=new ArrayList<Session>();
        for(var frozen:shared.read(tenant,id,ticket,clock.instant())){
            var snapshot=frozen.snapshot();
            var target=snapshot.target();
            try{
                var proposal=reviews.find(target,snapshot.id());
                if(proposal==null&&ticket==null)continue;
                if(!WorkspaceExtensions.local().changeResourceHandle(target.product(),frozen.resource()).equals(target.handle()))continue;
                var participant=tasks.restoreWorkspaceParticipant(target.actor(),target.authorizationRevision(),frozen.applicant());
                if(!tenant.equals(tenant(participant)))continue;
                if(proposal==null){
                    results.add(new Session(new WorkspaceMutationPlans.Preview(snapshot.stored().plan(),frozen.paths()),participant,frozen.resource()));
                    continue;
                }
                if(!proposal.stored().plan().equals(snapshot.stored().plan()))continue;
                var session=new Session(proposal.stored(),participant,frozen.resource());
                if(proposal.state()==WorkspaceMutationReviews.State.APPROVED){
                    session.reviewer=tasks.restoreWorkspaceParticipant(proposal.reviewer(),proposal.reviewerRevision(),proposal.reviewerScope());
                    if(!tenant.equals(tenant(session.reviewer)))continue;
                }
                boolean direct=proposal.state()==WorkspaceMutationReviews.State.DIRECT;
                var recorded=ledger.recordedStatus(session.preview.plan(),direct?Path.DIRECT:Path.SUBMIT);
                session.state=recorded!=null?recorded.name():direct?"UNKNOWN":proposal.state().name();
                results.add(session);
            }catch(SecurityException | TaskService.Conflict stale){
                // Stale authority must never become an unsubmitted preview again.
            }
        }
        return results;
    }

    Object command(String id,AccessControl.Principal supplied,JsonNode input) throws Exception {
        var actor=current(supplied,id);
        String op=WorkspaceBatchPreview.text(input,"operation");
        boolean list=op.equals("LIST");
        boolean after=list && input.has("after");
        String cursor=after ? WorkspaceBatchPreview.text(input,"after") : null;
        if (input.size()!=(list && !after?1:2)) throw new IllegalArgumentException("REQUEST_INVALID");
        String ticket=list ? null : WorkspaceBatchPreview.text(input,"id");
        var items=new ArrayList<Map<String,Object>>();
        for (var session:visibleSessions(tenant(actor),id,ticket).reversed()) {
            var plan=session.preview.plan();
            var target=plan.target();
            if (!target.connection().equals(id) || !target.tenant().equals(tenant(actor))
                    || !list && !plan.id().equals(ticket)) continue;
            boolean mine=actor.id.equals(target.actor());
            if (!mine && (!approves(actor,id) || !"PROPOSED".equals(session.state))) continue;
            if (cursor!=null) {
                if (plan.id().equals(cursor)) cursor=null;
                continue;
            }
            if (!list) {
                synchronized(session) { return transition(session,current(actor,id),op); }
            }
            if ("PREVIEW".equals(session.state)) continue;
            try {
                verify(session);
                if (mine) WorkspaceScalarPreview.paths(actor,id);
            } catch(SecurityException | TaskService.Conflict revoked) { continue; }
            var item=plan.items().getFirst();
            items.add(Map.of("id",plan.id(),"actor",target.actor(),"mine",mine,"state",session.state,
                    "capability",target.schemaRevision(),"command",plan.preview(),
                    "resource",session.resource,"original",item.expected().get("value").text(),
                    "replacement",item.proposed().get("value").text(),"expiresAt",plan.expiresAt().toString()));
            if(items.size()==20) return Map.of("items",items,"next",plan.id());
        }
        if(!list) throw denied();
        if(cursor!=null) throw new TaskService.Conflict("WORKSPACE_MUTATION_CONFLICT");
        return Map.of("items",items);
    }

    private Object transition(Session session,AccessControl.Principal actor,String op) throws Exception {
        var plan=session.preview.plan();
        var target=plan.target();
        var id=target.connection();
        var row=verify(session);
        var applicant=current(session.applicant,id);
        var paths=WorkspaceScalarPreview.paths(applicant,id);
        boolean mine=actor.id.equals(target.actor());
        var action=switch(op) {
            case "SUBMIT" -> WorkspaceWrites.Action.PROPOSE;
            case "DIRECT" -> WorkspaceWrites.Action.EXECUTE_DIRECT;
            case "EXECUTE" -> WorkspaceWrites.Action.EXECUTE;
            case "APPROVE" -> WorkspaceWrites.Action.APPROVE;
            case "REJECT" -> WorkspaceWrites.Action.REJECT;
            case "CANCEL" -> WorkspaceWrites.Action.CANCEL;
            default -> throw new IllegalArgumentException("REQUEST_INVALID");
        };
        boolean review=op.equals("APPROVE") || op.equals("REJECT");
        if (review ? mine || !approves(actor,id) : !mine || !Objects.equals(actor.writeScope,applicant.writeScope))
            throw denied();
        var scope=WorkspaceScalarPreview.scope();
        String expected=switch(op) {
            case "DIRECT","SUBMIT" -> "PREVIEW";
            case "EXECUTE" -> "APPROVED";
            default -> "PROPOSED";
        };
        if (!expected.equals(session.state) || !clock.instant().isBefore(plan.expiresAt()))
            throw new TaskService.Conflict("WORKSPACE_MUTATION_CONFLICT");
        var reviewer=op.equals("EXECUTE") ? current(session.reviewer,id) : null;
        if (reviewer!=null && !approves(reviewer,id)) throw denied();
        if (op.equals("DIRECT") && (!paths.contains(Path.DIRECT) || !session.preview.paths().contains(Path.DIRECT))
                || op.equals("SUBMIT") && (!paths.contains(Path.SUBMIT) || !session.preview.paths().contains(Path.SUBMIT)))
            throw denied();
        audit(action,WorkspaceWrites.Stage.REQUESTED,actor,plan,"REQUESTED");
        try {
            if (expected.equals("PREVIEW")) {
                saveLocator(session,null);
                var proposal=reviews.reserve(session.preview,target,scope,paths,actor.id,Path.valueOf(op));
                session.state=proposal.state().name();
            } else if (!op.equals("EXECUTE")) {
                var decision=switch(op) {
                    case "APPROVE" -> WorkspaceMutationReviews.State.APPROVED;
                    case "REJECT" -> WorkspaceMutationReviews.State.REJECTED;
                    default -> WorkspaceMutationReviews.State.CANCELLED;
                };
                if (op.equals("APPROVE")) saveLocator(session,actor);
                var proposal=reviews.decide(target,plan.id(),decision,scope,paths,actor.id,actor.authorizationRevision,review,actor.writeScope);
                if (op.equals("APPROVE")) session.reviewer=actor;
                session.state=proposal.state().name();
            }
            if (op.equals("DIRECT") || op.equals("EXECUTE")) {
                var binding=WorkspaceScalarPreview.bind(target,row,session.resource);
                session.state="UNKNOWN";
                var admission=reviews.execute(ledger,plan.id(),binding,scope,paths,actor.id,
                        reviewer==null?null:reviewer.authorizationRevision,reviewer!=null);
                session.state=admission.status().name();
            }
        } catch(Exception failure) {
            audit(action,WorkspaceWrites.Stage.FINISHED,actor,plan,session.state.equals("UNKNOWN")?"UNKNOWN":"DENIED");
            throw failure;
        }
        audit(action,WorkspaceWrites.Stage.FINISHED,actor,plan,session.state);
        return Map.of("id",plan.id(),"state",session.state);
    }

    private void audit(WorkspaceWrites.Action action,WorkspaceWrites.Stage stage,AccessControl.Principal actor,
                       Plan plan,String code) {
        tasks.recordWorkspaceWrite(new WorkspaceWrites.AuditEvent(action,stage,actor.id,actor.role,
                plan.target().connection(),plan.id(),code,node,null,null,UUID.randomUUID().toString(),
                clock.instant().toString(),null,1,actor.auditDisplayName));
    }
}
