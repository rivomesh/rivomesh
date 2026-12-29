package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.Model;
import io.github.rivomesh.api.WorkspaceExtension.*;
import io.github.rivomesh.platform.WorkspaceWrites.Profile;
import io.github.rivomesh.platform.WorkspaceResultReferences.Plan;
import java.sql.Types;
import java.io.IOException;
import io.github.rivomesh.cdc.Codec;
import java.util.*;

import static io.github.rivomesh.platform.AccountGrants.Permission.*;

/** Converts verified result plans to the existing typed ledger format. Never accepts submitted SQL. */
final class WorkspacePlanAdmission {
    enum Path { SUBMIT, DIRECT }

    record Submission(String result, Plan plan, Path path, String reason) {
        @Override public String toString() { return "Submission " + plan.planId(); }
    }

    static Submission resolve(WorkspaceResultReferences references, WorkspaceResultReferences.Scope owner, JsonNode input) {
        if (input==null || !input.isObject() || input.size()!=4) throw invalid();
        String id = WorkspaceBatchPreview.text(input,"planId");
        String reason = WorkspaceBatchPreview.text(input,"reason");
        var version = input.path("version");
        if (!version.isIntegralNumber() || !version.canConvertToInt() || version.intValue()<1) throw invalid();
        Path path;
        try { path = Path.valueOf(WorkspaceBatchPreview.text(input,"action")); }
        catch (IllegalArgumentException unsupported) { throw invalid(); }
        String result = references.resultForPlan(owner,id,version.intValue());
        var plan = references.requirePlan(owner,result,id,version.intValue());
        if (plan.bindingRevision()==null || !plan.availableActions().contains(path.name())) throw invalid();
        return new Submission(result,plan,path,reason);
    }

    record Claim(String planId, int version, Path path, String digest, String intentId) {}

    // Called under the owner ledger lock. A partial claim can only resume with identical input.
    static Claim reserve(WorkspaceWriteStore store, WorkspaceResultReferences.Scope scope, Plan plan,
                         String bindingRevision, Path path, String reason, String requestId) throws IOException {
        if (reason == null || reason.isBlank() || reason.length()>512 || requestId==null || requestId.isBlank()
                || requestId.length()>128 || !plan.availableActions().contains(path.name())) throw invalid();
        String requestKey = "batch-request-"+Codec.sha256(Codec.encode(List.of(scope.tenant(),scope.actor(),
                scope.connection(),requestId)));
        String planKey = "batch-plan-"+Codec.sha256(plan.planId());
        String digest = Codec.sha256(Model.JSON.writeValueAsString(List.of(scope,plan,bindingRevision,path,reason,requestId)));
        Claim request = store.read(requestKey,Claim.class);
        Claim existing = store.read(planKey,Claim.class);
        if (request!=null && !request.digest().equals(digest) || existing!=null && !existing.digest().equals(digest)
                || existing!=null && request!=null && !existing.equals(request))
            throw new TaskService.Conflict("REQUEST_ID_REUSED");
        Claim claim = existing!=null ? existing : request!=null ? request :
                new Claim(plan.planId(),plan.version(),path,digest,UUID.randomUUID().toString());
        if (existing==null) store.put(planKey,claim);
        if (request==null) store.put(requestKey,claim);
        return claim;
    }

    static Set<Path> paths(AccessControl.Principal current, String connection, boolean compatibleOwner) {
        if (!compatibleOwner || current == null) return Set.of();
        var paths = EnumSet.noneOf(Path.class);
        if (WorkspaceWrites.canWriteSql(current,connection,WORKSPACE_WRITE_SUBMIT)) paths.add(Path.SUBMIT);
        if (WorkspaceWrites.canWriteSql(current,connection,WORKSPACE_WRITE_DIRECT)) paths.add(Path.DIRECT);
        return Set.copyOf(paths);
    }

    static WorkspaceWrites.TableSpec table(Origin origin) {
        if (origin.denial()!=null || origin.identity()==null) throw invalid();
        var fields = new LinkedHashMap<String,BoundedSelect.Type>();
        Column key = null;
        for (var col : origin.columns()) {
            if (col.key()) {
                if (key!=null) throw invalid();
                key = col;
            } else if ((!col.writable() && !col.insertOnly()) || fields.put(col.name(),type(col))!=null) throw invalid();
        }
        if (key==null || fields.containsKey(key.name())) throw invalid();
        return new WorkspaceWrites.TableSpec(new BoundedSelect.Table(origin.schema(),origin.table()),
                key.name(),type(key),fields);
    }

    static List<WorkspaceWrites.Change> bind(Plan plan, Origin origin, Profile profile, String database,
                                             Planner compiler, long now) {
        var spec = profile.table();
        var descriptor = compiler.descriptor();
        if (plan.expiresAt()<=now || !descriptor.product().equals(plan.product())
                || descriptor.version()!=plan.capabilityVersion() || !descriptor.capability().equals("change.plan")
                || !database.equals(plan.database()) || !database.equals(origin.database())
                || origin.denial()!=null || !origin.schema().equals(spec.name().schema())
                || !origin.table().equals(spec.name().name()) || !plan.schema().equals(origin.schema())
                || !plan.table().equals(origin.table()) || profile.ddlColumn()!=null || profile.identity()==null
                || plan.lines().isEmpty() || plan.lines().size()>profile.maxRows()
                || plan.lines().size()>descriptor.rowLimit() || origin.columns().size()!=spec.fields().size()+1)
            throw invalid();
        var names = new HashSet<String>();
        for (int index=0; index<origin.columns().size(); index++) {
            var col = origin.columns().get(index);
            if (col.ordinal()!=index || !names.add(col.name()) || col.key()!=col.name().equals(spec.key())
                    || type(col)!=(col.key()?spec.keyType():spec.fields().get(col.name()))) throw invalid();
        }
        var changes = new ArrayList<WorkspaceWrites.Change>();
        var keys = new HashSet<Long>();
        for (var line : plan.lines()) {
            if (!descriptor.actions().contains(line.action()) || line.action()==Action.DELETE && !profile.allowDelete())
                throw invalid();
            var change = new Change(line.action(),line.before(),line.after());
            if (!compiler.compile(origin,change).equals(line.statement())) throw invalid();
            var before = convert(origin,line.before());
            var after = convert(origin,line.after());
            boolean insert = line.action()==Action.INSERT;
            JsonNode key = (insert ? after : before).remove(spec.key());
            if (key==null || !key.isIntegralNumber() || !keys.add(key.longValue())
                    || !insert && !before.keySet().equals(spec.fields().keySet())
                    || !spec.fields().keySet().containsAll(after.keySet())) throw invalid();
            changes.add(new WorkspaceWrites.Change(WorkspaceWrites.Operation.valueOf(line.action().name()),key,after,before));
        }
        if (Model.JSON.valueToTree(changes).toString().getBytes(java.nio.charset.StandardCharsets.UTF_8).length
                > WorkspaceWrites.MAX_BATCH_BYTES) throw invalid();
        return List.copyOf(changes);
    }

    private static BoundedSelect.Type type(Column col) {
        return switch (col.jdbcType()) {
            case Types.INTEGER, Types.SMALLINT -> BoundedSelect.Type.INTEGER;
            case Types.BIGINT -> BoundedSelect.Type.BIGINT;
            case Types.VARCHAR, Types.NVARCHAR, Types.LONGVARCHAR, Types.ARRAY, Types.TIMESTAMP -> BoundedSelect.Type.TEXT;
            default -> throw invalid();
        };
    }

    private static Map<String,JsonNode> convert(Origin origin,List<Value> fields) {
        var data = new HashMap<String,JsonNode>();
        for (var field : fields) {
            var column = origin.columns().get(field.ordinal());
            var type = type(column);
            Object value = field.value()==null ? null : switch(type) {
                case INTEGER -> Integer.valueOf(field.value());
                case BIGINT -> Long.valueOf(field.value());
                case TEXT -> field.value();
                default -> throw invalid();
            };
            if (value!=null) type.validate(value);
            // JSON reload uses IntNode for small integral values, including BIGINT keys.
            if (value instanceof Long n && n>=Integer.MIN_VALUE && n<=Integer.MAX_VALUE) value=n.intValue();
            if (data.put(column.name(),Model.JSON.valueToTree(value))!=null) throw invalid();
        }
        return data;
    }

    private static IllegalArgumentException invalid() { return new IllegalArgumentException("WORKSPACE_BATCH_INVALID"); }
}
