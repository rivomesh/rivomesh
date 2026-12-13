package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import java.sql.*;
import java.util.*;
import org.junit.jupiter.api.*;
import static org.junit.jupiter.api.Assertions.*;

class CommandDispatchTest {
    AgentDirectoryTest owner;GlobalTaskStoreTest fixture;DurableCommands a,b;
    @BeforeEach void initialize()throws Exception{
        owner=new AgentDirectoryTest();owner.initialize();fixture=owner.fixture;keepLeaseCurrent();owner.a.register(owner.lease,fixture.directory);
        a=new DurableCommands(fixture.config.cluster,fixture.access,fixture.a,1);b=new DurableCommands(fixture.config.cluster,fixture.access,fixture.b,1);
        fixture.a.create("job","a",fixture.directory,"password: private-source","import_task_job",fixture.admin);
    }
    // This unit fixture has no heartbeat thread; expiry/refencing is changed explicitly in each case.
    void keepLeaseCurrent()throws Exception{owner.sql("UPDATE rivomesh_control.rmc_node SET lease_until=9223372036854775807");}
    AccessControl.Principal admin(){return AccountDirectory.authenticate(fixture.access.accounts(),"Bearer "+GlobalTaskStoreTest.TOKEN);}
    TaskRequest action(String id,String action)throws Exception{
        TaskRequest r=TaskRequest.of(TaskRequest.Kind.ACTION,"job");r.requestId=id;r.action=action;r.revision=fixture.a.get("job",admin()).revision;
        if("VALIDATE".equals(action)){r.validation=new ValidationRequest();r.validation.targets.add("pg");}return r;
    }
    DurableCommands.Dispatch claim(String id)throws Exception{return b.claim(id,owner.b,owner.lease,fixture.directory);}
    void complete(DurableCommands.Dispatch dispatch,String phase,String code)throws Exception{b.complete(dispatch,phase,code,owner.b,owner.lease,fixture.directory);}
    TaskRequest bind(DurableCommands.Dispatch dispatch,String localRevision)throws Exception{
        TaskRequest r=dispatch.command.request.snapshot();r.revision=localRevision;return b.bindLocal(dispatch,r,owner.b,owner.lease,fixture.directory);
    }
    @Test void remoteEntryAdmitsAndOwnerPersistsTheExactLocalRequestBeforeAcknowledging()throws Exception{
        TaskRequest request=action("request_check_job","CHECK");a.enqueue(request,admin());assertEquals(Arrays.asList(request.requestId),b.pending(owner.b,owner.lease,fixture.directory,10));
        DurableCommands.Dispatch ticket=claim(request.requestId);assertEquals("DISPATCHED",a.view(request.requestId,admin()).get("status"));assertNotNull(ticket.actor);
        assertEquals("local-revision-before-dispatch",bind(ticket,"local-revision-before-dispatch").revision);
        complete(ticket,"ACCEPTED","LOCAL_OPERATION_ACCEPTED");assertEquals("ACCEPTED",a.view(request.requestId,admin()).get("status"));
        complete(ticket,"SUCCEEDED","CHECKED");complete(ticket,"SUCCEEDED","CHECKED");assertEquals("SUCCEEDED",a.view(request.requestId,admin()).get("status"));assertTrue(a.pending(owner.a,owner.lease,fixture.directory,10).isEmpty());
        assertEquals("COMMAND_OUTCOME_CHANGED",assertThrows(TaskService.Conflict.class,()->complete(ticket,"FAILED","FAILED_AFTER_SUCCESS")).getMessage());
        // A terminal command releases pending capacity without deleting its replay receipt.
        a.enqueue(action("request_stop_job","STOP"),admin());assertEquals("SUCCEEDED",a.enqueue(request,admin()).get("status"));
    }
    @Test void lostReplyAndOwnerReopenKeepTheOriginalLocalRevision()throws Exception{
        a.enqueue(action("request_check_job","CHECK"),admin());DurableCommands.Dispatch first=claim("request_check_job");bind(first,"local-original");
        owner.registry.stopped(owner.lease);owner.lease=owner.registry.register(ControlStoreTest.node("a"),Collections.emptyList());keepLeaseCurrent();owner.a.register(owner.lease,fixture.directory);
        DurableCommands reopened=new DurableCommands(fixture.config.cluster,fixture.access,fixture.b,1);DurableCommands.Dispatch recovered=reopened.claim("request_check_job",owner.b,owner.lease,fixture.directory);
        assertEquals("local-original",recovered.command.localRequest.revision);assertEquals("COMMAND_LOCAL_REVISION_CHANGED",assertThrows(TaskService.Conflict.class,()->bind(recovered,"a-new-local-revision")).getMessage());
        assertThrows(ControlStore.Fenced.class,()->complete(first,"SUCCEEDED","CHECKED"));complete(recovered,"SUCCEEDED","CHECKED");assertEquals("SUCCEEDED",a.view("request_check_job",admin()).get("status"));
    }
    @Test void revocationBeforeDispatchRejectsWithoutCreatingALocalRequest()throws Exception{
        a.enqueue(action("request_check_job","CHECK"),admin());changeDirectory();assertNull(claim("request_check_job"));assertEquals("REJECTED",b.view("request_check_job",admin()).get("status"));assertEquals("AUTHORIZATION_CHANGED",b.view("request_check_job",admin()).get("code"));
    }
    @Test void revocationAfterLocalAcceptanceStillAllowsTheServiceToRecordItsRealOutcome()throws Exception{
        a.enqueue(action("request_check_job","CHECK"),admin());DurableCommands.Dispatch ticket=claim("request_check_job");bind(ticket,"local-original");changeDirectory();
        DurableCommands.Dispatch recovered=claim("request_check_job");assertNull(recovered.actor);assertNotNull(recovered.command.localRequest);complete(recovered,"SUCCEEDED","CHECKED");assertEquals("SUCCEEDED",b.view("request_check_job",admin()).get("status"));
    }
    @Test void revocationBetweenClaimAndLocalBindingPreventsNewExecution()throws Exception{
        a.enqueue(action("request_check_job","CHECK"),admin());DurableCommands.Dispatch ticket=claim("request_check_job");changeDirectory();assertEquals("AUTHORIZATION_CHANGED",assertThrows(TaskService.Conflict.class,()->bind(ticket,"local-original")).getMessage());complete(ticket,"REJECTED","AUTHORIZATION_CHANGED");
    }
    @Test void scopedCommandSurvivesUnrelatedGrantsAndRechecksRevocationAfterLocalBinding() throws Exception {
        owner.node.artifactSha256 = NodeDirectory.artifact();
        owner.registry.heartbeat(owner.lease, owner.node, List.of());
        keepLeaseCurrent();
        String operatorToken = "command-operator-private-token-at-least-32-bytes";
        editAccount("CREATE", null, "request_scoped_command_member", Map.of(
                "id", "command-operator", "role", "MEMBER", "enabled", true, "token", operatorToken, "nodeIds", List.of("a")));
        var controlGrant = Map.of("permission", "TASK_CONTROL", "scope", "SELECTED", "resourceIds", List.of("job"));
        editAccount("DIRECT_GRANTS_SAVE", "command-operator", "request_scoped_command_grant", Map.of("grants", List.of(controlGrant)));
        var request = action("request_scoped_command", "STOP");
        var actor = AccountDirectory.authenticate(fixture.access.accounts(), "Bearer " + operatorToken);
        a.enqueue(request, actor);

        editAccount("DIRECT_GRANTS_SAVE", "legacy-admin", "request_unrelated_command_grant", Map.of("grants",
                List.of(Map.of("permission", "GUIDE_READ", "scope", "ALL", "resourceIds", List.of()))));
        var ticket = claim(request.requestId);
        assertNotNull(ticket);
        assertTrue(TaskCommandAuthorization.scoped(ticket.command.actorRevision));
        assertEquals(fixture.access.accounts().revision, ticket.actor.authorizationRevision);
        bind(ticket, "local-control-revision");

        editAccount("DIRECT_GRANTS_SAVE", "command-operator", "request_scoped_command_revoke", Map.of("grants", List.of()));
        var resumed = claim(request.requestId);
        assertNull(resumed.actor);
        assertNotNull(resumed.command.localRequest);
        assertThrows(SecurityException.class, () ->
                b.currentDispatchActor(resumed, owner.b, owner.lease, fixture.directory));
        complete(resumed, "REJECTED", "AUTHORIZATION_CHANGED");
        assertEquals("REJECTED", b.view(request.requestId, admin()).get("status"));
    }

    @Test void authorizationProofForRoutineControlCannotAuthorizeRecoveryOrCreation() throws Exception {
        var current = fixture.access.accounts();
        var submittingAdmin = admin();
        var recovery = action("request_advanced_proof", "REPAIR_EXECUTE");
        var capture = action("request_capture_proof", "CAPTURE_EXCLUDE");
        var creation = TaskRequest.of(TaskRequest.Kind.CREATE, "job-created");
        var requests = List.of(recovery, capture, creation);
        String legacyProof = submittingAdmin.authorizationRevision;
        String routineProof = TaskCommandAuthorization.issue(submittingAdmin);
        assertTrue(TaskCommandAuthorization.scoped(routineProof));

        for (var request : requests) {
            assertFalse(TaskCommandAuthorization.supports(request));
            assertNull(TaskCommandAuthorization.resolve(current, submittingAdmin.id, "ADMIN", routineProof, request));
            assertNotNull(TaskCommandAuthorization.resolve(current, submittingAdmin.id, "ADMIN", legacyProof, request));
            assertNull(TaskCommandAuthorization.resolve(current, submittingAdmin.id, "OPERATOR", legacyProof, request));
        }

        editAccount("DIRECT_GRANTS_SAVE", submittingAdmin.id, "request_change_legacy_proof",
                Map.of("grants", List.of(Map.of("permission", "GUIDE_READ", "scope", "ALL", "resourceIds", List.of()))));
        var updated = fixture.access.accounts();
        assertEquals(current.browserRevision(), updated.browserRevision());
        assertNotEquals(current.revision, updated.revision);
        for (var request : requests)
            assertNull(TaskCommandAuthorization.resolve(updated, submittingAdmin.id, "ADMIN", legacyProof, request));
        assertNotNull(TaskCommandAuthorization.resolve(updated, submittingAdmin.id, "ADMIN", routineProof,
                action("request_routine_proof", "STOP")));
    }

    private void editAccount(String action, String id, String request, Map<String, Object> fields) throws Exception {
        var body = new LinkedHashMap<>(fields);
        body.put("expectedRevision", fixture.access.accounts().revision);
        fixture.access.mutate(action, id, Model.JSON.valueToTree(body), request, admin());
    }

    void changeDirectory()throws Exception{
        fixture.access.mutate("CREATE",null,Model.JSON.readTree("{\"expectedRevision\":\""+fixture.access.accounts().revision+"\",\"id\":\"viewer\",\"role\":\"VIEWER\",\"enabled\":true,\"taskIds\":[],\"token\":\"viewer-test-token-at-least-32-bytes\"}"),"request_create_viewer",admin());
    }
    @Test void cancellationOfAnUndispatchedParentNeverStartsTheParentLater()throws Exception{
        a.enqueue(action("request_validate_job","VALIDATE"),admin());a.enqueue(action("request_cancel_job","VALIDATE_CANCEL"),admin());
        assertEquals("request_cancel_job",b.pending(owner.b,owner.lease,fixture.directory,10).get(0));assertNull(claim("request_cancel_job"));assertEquals("CANCELLED",a.view("request_validate_job",admin()).get("status"));assertEquals("SUCCEEDED",a.view("request_cancel_job",admin()).get("status"));assertNull(claim("request_validate_job"));
    }
    @Test void cancellationWaitsForADispatchedParentReceiptAndThenUsesItsOwnLocalRevision()throws Exception{
        a.enqueue(action("request_validate_job","VALIDATE"),admin());DurableCommands.Dispatch parent=claim("request_validate_job");bind(parent,"local-before-validation");a.enqueue(action("request_cancel_job","VALIDATE_CANCEL"),admin());assertNull(claim("request_cancel_job"));
        assertEquals("PENDING",a.view("request_cancel_job",admin()).get("status"));complete(parent,"ACCEPTED","LOCAL_OPERATION_ACCEPTED");DurableCommands.Dispatch cancellation=claim("request_cancel_job");assertNotNull(cancellation);bind(cancellation,"local-after-validation");complete(cancellation,"SUCCEEDED","VALIDATION_CANCEL_REQUESTED");complete(parent,"FAILED","VALIDATION_CANCELLED");
    }
    @Test void historicalRecoveryReceiptsAreRedactedTaskScopedAndAvailableWithTheOwnerOffline()throws Exception{
        TaskRequest original=action("request_repair_receipt","REPAIR_EXECUTE");
        original.repair=new RepairRequest();
        original.repair.reportId=UUID.randomUUID().toString();
        original.repair.planId=UUID.randomUUID().toString();
        original.repair.approvedHash="f".repeat(64);
        a.enqueue(original,admin());
        DurableCommands.Dispatch dispatched=claim(original.requestId);
        bind(dispatched,"local-repair");complete(dispatched,"SUCCEEDED","REPAIR_COMPLETED");
        for(int i=0;i<21;i++){
            TaskRequest followup=action("request_post_repair_"+i,"CHECK");
            a.enqueue(followup,admin());
            DurableCommands.Dispatch ticket=claim(followup.requestId);
            bind(ticket,"local-check");complete(ticket,"SUCCEEDED","CHECKED");
        }
        Map<String,Object> recent=fixture.a.transaction("job",admin(),(c,task,actor)->
                Map.of("operations",a.operations(c,task.id,actor)));
        assertFalse(Model.JSON.writeValueAsString(recent).contains(original.requestId));
        fixture.a.create("other","a",fixture.directory,"password: private-source","import_task_other",admin());
        owner.registry.stopped(owner.lease);
        Map<String,Object> receipt=b.recoveryReceipt("job",original.requestId,admin());
        assertEquals(receipt,a.recoveryReceipt("job",original.requestId,admin()));
        assertEquals("CONTROL_OPERATION",receipt.get("kind"));
        assertEquals("REPAIR_COMPLETED",receipt.get("code"));
        assertEquals(Map.of("reportId",original.repair.reportId,"repairPlanId",original.repair.planId),receipt.get("references"));
        assertFalse(Model.JSON.writeValueAsString(receipt).contains(original.repair.approvedHash));
        assertFalse(receipt.containsKey("result"));
        assertThrows(NoSuchElementException.class,()->b.recoveryReceipt("other",original.requestId,admin()));
        assertThrows(NoSuchElementException.class,()->b.recoveryReceipt("job","request_post_repair_1",admin()));

        fixture.access.mutate("CREATE",null,Model.JSON.readTree("{\"expectedRevision\":\""+fixture.access.accounts().revision
                +"\",\"id\":\"receipt-viewer\",\"role\":\"VIEWER\",\"enabled\":true,\"taskIds\":[\"job\"],\"nodeIds\":[\"a\"],"
                +"\"token\":\"receipt-viewer-test-token-at-least-32-bytes\"}"),"request_add_receipt_viewer",admin());
        AccessControl.Principal viewer=AccountDirectory.authenticate(fixture.access.accounts(),"Bearer receipt-viewer-test-token-at-least-32-bytes");
        assertThrows(SecurityException.class,()->b.recoveryReceipt("job",original.requestId,viewer));
    }
    @Test void changedPayloadWrongDirectoryExpiredLeaseAndFalseSuccessAreRejected()throws Exception{
        a.enqueue(action("request_check_job","CHECK"),admin());DurableCommands.Dispatch ticket=claim("request_check_job");
        assertEquals("COMMAND_LOCAL_REQUEST_REQUIRED",assertThrows(TaskService.Conflict.class,()->complete(ticket,"SUCCEEDED","CHECKED")).getMessage());TaskRequest altered=ticket.command.request.snapshot();altered.action="STOP";
        assertEquals("COMMAND_LOCAL_PAYLOAD_CHANGED",assertThrows(TaskService.Conflict.class,()->b.bindLocal(ticket,altered,owner.b,owner.lease,fixture.directory)).getMessage());
        assertThrows(TaskService.Conflict.class,()->b.claim("request_check_job",owner.b,owner.lease,UUID.randomUUID().toString()));owner.sql("UPDATE rivomesh_control.rmc_node SET lease_until=0");assertThrows(ControlStore.Expired.class,()->claim("request_check_job"));assertThrows(ControlStore.Expired.class,()->complete(ticket,"REJECTED","OWNER_LOST"));
    }
}
