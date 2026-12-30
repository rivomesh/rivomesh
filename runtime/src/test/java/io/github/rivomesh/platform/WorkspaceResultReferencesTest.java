package io.github.rivomesh.platform;

import io.github.rivomesh.api.WorkspaceExtension.*;
import io.github.rivomesh.platform.WorkspaceResultReferences.Scope;
import org.junit.jupiter.api.Test;
import java.sql.Types;
import java.time.Clock;
import java.util.List;
import java.util.Set;
import static org.junit.jupiter.api.Assertions.*;
import java.time.Instant;
import java.time.ZoneId;

class WorkspaceResultReferencesTest {
    private final Scope owner = new Scope("tenant","user","session","conn","db","rev","permission");
    private final Origin origin = new Origin("db","schema","items",List.of(
            new Column(0,"id",Types.BIGINT,true,false), new Column(1,"value",Types.VARCHAR,false,true)),null);
    private final List<Value> row = List.of(new Value(0,"9223372036854775807"), new Value(1,null));
    private long now;
    private final Clock clock = new Clock() {
        public ZoneId getZone() { return ZoneId.of("UTC"); }
        public Clock withZone(ZoneId zone) { return Clock.fixed(instant(), zone); }
        public Instant instant() { return Instant.ofEpochMilli(now); }
    };
    private final WorkspaceResultReferences references = new WorkspaceResultReferences(clock);

    @Test void emptyDefaultDatabaseRetainsReferencesButNeverPhysicalIdentity() {
        var identity = new io.github.rivomesh.api.JdbcWorkspaceWriteProvider.Identity("db","1","2","fingerprint");
        var source = new Origin("db","schema","items",origin.columns(),null,identity);
        var table = new NativeSqlWorkspace.Tabular(List.of("id","value"),List.of(),null,false).describe(source,null);
        var execution = new NativeSqlWorkspace.Execution(List.of(table),1,false);
        assertEquals("db",execution.editDatabase(null));
        assertEquals("other",execution.editDatabase("other"));
        assertNull(new NativeSqlWorkspace.Execution(List.of(table,table),1,false).editDatabase(null));
        assertNull(new NativeSqlWorkspace.Execution(List.of(table),1,true).editDatabase(null));
        var bound = references.bind(execution,owner);
        assertEquals(Set.of(Action.INSERT), bound.verifiedActions());
        assertEquals(identity,bound.results().getFirst().origin().identity());
        var output = bound.publicResult(List.of()).results().getFirst();
        assertNull(output.origin().identity());
        assertNotNull(output.references());
        assertTrue(output.references().rows().isEmpty());
        assertNull(execution.publicResult(List.of()).results().getFirst().origin().identity());
    }

    @Test void editActionsRequireOneSignedResultAndRemainSubjectToGrants() {
        var table = new NativeSqlWorkspace.Tabular(List.of("id","value"),List.of(List.of("1","text")),null,false)
                .describe(origin,null);
        var execution = new NativeSqlWorkspace.Execution(List.of(table),1,false);
        assertTrue(execution.verifiedActions().isEmpty());
        var signed = references.bind(execution,owner);
        assertEquals(Set.of(Action.INSERT,Action.UPDATE,Action.DELETE),signed.verifiedActions());
        var result = signed.results().getFirst();
        assertTrue(new NativeSqlWorkspace.Execution(List.of(result,result),1,false).verifiedActions().isEmpty());
        assertTrue(new NativeSqlWorkspace.Execution(List.of(result),1,true).verifiedActions().isEmpty());
        var keyOnly = new Origin("db","schema","items",List.of(origin.columns().getFirst()),null);
        var keys = new NativeSqlWorkspace.Tabular(List.of("id"),List.of(List.of("1")),null,false).describe(keyOnly,null);
        var bound = references.bind(new NativeSqlWorkspace.Execution(List.of(keys),1,false),owner);
        assertEquals(Set.of(Action.INSERT,Action.DELETE),bound.verifiedActions());

        var extensions = WorkspaceExtensions.index(List.of(new WorkspaceExtensionsTest.Fixture()));
        assertTrue(extensions.editing("unknown",true,signed.verifiedActions()).isEmpty());
        assertTrue(extensions.editing("new-db",false,signed.verifiedActions()).stream().noneMatch(WorkspaceExtensions.Decision::allowed));
        assertEquals(List.of(Action.UPDATE),extensions.editing("new-db",true,signed.verifiedActions()).stream()
                .filter(WorkspaceExtensions.Decision::allowed).map(WorkspaceExtensions.Decision::action).toList());
    }

    @Test void rowLimitPreservesCompleteRowsOnly() {
        var columns = List.of("id","value");
        var rows = List.of(List.of("1","value"));
        var limited = new NativeSqlWorkspace.Tabular(columns,rows,null,true,List.of(),List.of(),origin,null,true);
        var result = references.bind(new NativeSqlWorkspace.Execution(List.of(limited),1,false),owner)
                .publicResult(List.of()).results().getFirst();
        assertTrue(result.truncated());
        assertTrue(result.moreRows());
        assertEquals(1,result.references().rows().size());
        for (var unsafe : List.of(
                new NativeSqlWorkspace.Tabular(columns,rows,null,true).describe(origin,null),
                new NativeSqlWorkspace.Tabular(columns,rows,null,true,List.of(),
                        List.of(new NativeSqlWorkspace.CellIndex(0,1)),origin,null,true))) {
            assertNull(references.bind(new NativeSqlWorkspace.Execution(List.of(unsafe),1,false),owner)
                    .results().getFirst().references());
        }
    }

    @Test void restrictedSnapshotsRequireExactCompleteProjection() throws Exception {
        var id=new ConnectionQuery.OutputColumn("id",false);
        var text=new ConnectionQuery.OutputColumn("value",false);
        var masked=new ConnectionQuery.OutputColumn("value",true);
        WorkspaceResultReferences.Issuer issuer=rows->references.issue(owner,rows.origin(),rows.originals());
        for (var columns:List.of(List.of(id),List.of(text,id),List.of(id,masked),List.of(id,text))) {
            for (boolean more:List.of(false,true)) for (boolean clipped:List.of(false,true)) {
                var result=new ConnectionQuery.Result(java.util.UUID.randomUUID(),"rev","node",Instant.EPOCH,
                        columns,List.of(List.of("1",""),java.util.Arrays.asList("2",null)),more||clipped,origin,more,clipped);
                var ticket=references.bind(result,issuer);
                if (clipped || !columns.equals(List.of(id,text))) {
                    assertNull(ticket);
                    continue;
                }
                assertEquals("",references.resolve(owner,origin,ticket.result(),ticket.rows().getFirst()).getLast().value());
                assertNull(references.resolve(owner,origin,ticket.result(),ticket.rows().getLast()).getLast().value());
            }
        }
    }

    @Test void bothQueryPathsRejectUntrustedProjectionBeforeCallingTheIssuer() throws Exception {
        WorkspaceResultReferences.Issuer reject = rows -> fail("must not issue references");
        var denied = new Origin(null,null,null,List.of(),"UNSUPPORTED_SELECT");
        var rows = List.of(List.of("1","note"));
        for (var names : List.of(List.of("id"), List.of("value","id"), List.of("id","other"), List.of("id","value"))) {
            for (var source : List.of(origin, denied)) {
                // With a valid origin and exact projection, only an unexplained truncation disqualifies this result.
                boolean unknownTruncation = names.equals(List.of("id","value")) && source == origin;
                var data = new NativeSqlWorkspace.Tabular(names,rows,null,unknownTruncation).describe(source,null);
                var nativeResult = references.bind(new NativeSqlWorkspace.Execution(List.of(data),1,false), reject);
                assertNull(nativeResult.results().getFirst().references());
                var columns = names.stream().map(name -> new ConnectionQuery.OutputColumn(name,false)).toList();
                var restricted = new ConnectionQuery.Result(java.util.UUID.randomUUID(),"rev","node",Instant.EPOCH,
                        columns,rows,unknownTruncation,source,false,false);
                assertNull(references.bind(restricted, reject));
            }
        }
    }

    @Test void boundToSnapshotAndOwner() {
        var a = references.issue(owner,origin,List.of(row));
        var b = references.issue(owner,origin,List.of(row));
        var handle = a.rows().getFirst();
        assertFalse(a.toString().contains(row.getFirst().value()));
        assertEquals(row,references.resolve(owner,origin,a.result(),handle));
        assertThrows(IllegalArgumentException.class,()->references.resolve(owner,origin,b.result(),handle));
        for (var changed : List.of(new Scope("other","user","session","conn","db","rev","permission"),
                new Scope("tenant","user","session","conn","db","rev2","permission"),
                new Scope("tenant","user","session","conn","db","rev","revoked")))
            assertThrows(IllegalArgumentException.class,()->references.resolve(changed,origin,a.result(),handle));
        var other = new Origin("db","other","items",origin.columns(),null);
        assertThrows(IllegalArgumentException.class,()->references.resolve(owner,other,a.result(),handle));
        now = a.expiresAt();
        assertThrows(IllegalArgumentException.class,()->references.resolve(owner,origin,a.result(),handle));
    }

    @Test void rejectsAmbiguousOrIncompleteRowsAndRevokes() {
        assertThrows(IllegalArgumentException.class,()->references.issue(owner,origin,List.of(row,row)));
        assertThrows(IllegalArgumentException.class,()->references.issue(owner,origin,List.of(List.of(row.getFirst()))));
        assertThrows(IllegalArgumentException.class,()->references.issue(owner,origin,List.of(row.reversed())));
        assertTrue(references.issue(owner,origin,List.of()).rows().isEmpty());
        var a = references.issue(owner,origin,List.of(row));
        references.revoke(owner);
        assertThrows(IllegalArgumentException.class,()->references.resolve(owner,origin,a.result(),a.rows().getFirst()));
    }

    @Test void previewRejectsUntrustedStatementsColumnsAndDuplicateKeys() throws Exception {
        var ticket = references.issue(owner,origin,List.of(row));
        var planner = new Planner() {
            public Descriptor descriptor() {
                return new Descriptor("TEST","change.plan",1,View.TABLE,java.util.Set.of(Action.UPDATE,Action.INSERT),2);
            }
            public Statement compile(Origin origin, Change change) { return new Statement("UPDATE",change.after()); }
        };
        var input=io.github.rivomesh.Model.JSON.readTree("""
                {"revision":"rev","database":"db","role":"SOURCE","result":"%s","changes":[
                  {"action":"UPDATE","row":"%s","fields":[{"ordinal":1,"value":"test"}]}]}
                """.formatted(ticket.result(),ticket.rows().getFirst()));
        var prior=references.preview(owner,planner,input);
        var preview=references.preview(owner,planner,input);
        assertThrows(IllegalArgumentException.class,
                ()->references.requirePlan(owner,ticket.result(),prior.planId(),prior.version()));
        assertEquals(preview,references.requirePlan(owner,ticket.result(),preview.planId(),preview.version()));
        assertTrue(preview.availableActions().isEmpty());
        var admission=io.github.rivomesh.Model.JSON.createObjectNode().put("planId",preview.planId())
                .put("version",preview.version()).put("action","SUBMIT").put("reason","ticket");
        Runnable rejectAdmission=()->assertThrows(IllegalArgumentException.class,
                ()->WorkspacePlanAdmission.resolve(references,owner,admission));
        rejectAdmission.run();
        references.authorize(owner,ticket.result(),preview,"profile",java.util.Set.of(WorkspacePlanAdmission.Path.SUBMIT));
        var resolved=WorkspacePlanAdmission.resolve(references,owner,admission);
        assertEquals(ticket.result(),resolved.result());
        assertEquals("profile",resolved.plan().bindingRevision());
        for (String fieldName : List.of("sql","changes","database","profileRevision","result","requestId")) {
            admission.put(fieldName,"forged");rejectAdmission.run();admission.remove(fieldName);
        }
        admission.put("action","DIRECT");rejectAdmission.run();
        admission.put("action","SUBMIT").put("version",1.5);rejectAdmission.run();
        admission.put("version",prior.version());rejectAdmission.run();
        admission.put("version",preview.version()).put("reason","  ");rejectAdmission.run();
        assertEquals(row,preview.lines().getFirst().before());
        var root=(com.fasterxml.jackson.databind.node.ObjectNode)input;
        var changes=(com.fasterxml.jackson.databind.node.ArrayNode)root.get("changes");
        var first=(com.fasterxml.jackson.databind.node.ObjectNode)changes.get(0);
        Runnable reject=()->assertThrows(IllegalArgumentException.class,
                ()->WorkspaceBatchPreview.compile(references,owner,planner,input));
        root.put("sql","client supplied");reject.run();root.remove("sql");
        root.put("database","different");reject.run();root.put("database","db");
        changes.add(first.deepCopy());reject.run();changes.remove(1);
        changes.add(io.github.rivomesh.Model.JSON.readTree("""
                {"action":"INSERT","temporaryId":"new-1","fields":[{"ordinal":0,"value":"9223372036854775807"}]}
                """));reject.run();changes.remove(1);
        first.put("row","forged");reject.run();first.put("row",ticket.rows().getFirst());
        var field=(com.fasterxml.jackson.databind.node.ObjectNode)first.get("fields").get(0);
        field.put("ordinal",0);reject.run();
        field.put("ordinal",2);reject.run();
        changes.removeAll();reject.run();
        var empty = references.issue(owner,origin,List.of());
        root.put("result",empty.result());
        for (int i=1; i<=3; i++) {
            changes.add(io.github.rivomesh.Model.JSON.readTree("""
                    {"action":"INSERT","temporaryId":"new-%d","fields":[{"ordinal":0,"value":"%d"}]}
                    """.formatted(i,i)));
            if (i<=2) assertEquals(i,WorkspaceBatchPreview.compile(references,owner,planner,input).lines().size());
            else reject.run();
        }
    }
}
