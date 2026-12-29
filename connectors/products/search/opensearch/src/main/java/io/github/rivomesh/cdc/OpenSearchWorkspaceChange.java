package io.github.rivomesh.cdc;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

/** Default routing only. The caller must retain the claim on any ambiguous response. */
final class OpenSearchWorkspaceChange {
    private OpenSearchWorkspaceChange() {}

    record Patch(String id,long sequence,long term,String field,String value) {
        @Override public String toString() { return "Patch[redacted]"; }
    }
    record Receipt(int ordinal,int status) {}

    static List<Receipt> update(OpenSearchHttp api, String index, String uuid, List<Patch> changes) throws Exception {
        if (!OpenSearchHttp.index(index) || uuid==null || uuid.isBlank() || changes.isEmpty() || changes.size()>25)
            throw new IllegalArgumentException("WORKSPACE_CHANGE_INVALID");
        var description = api.json("GET","/"+index,null);
        if (description.size()!=1 || !uuid.equals(description.path(index).at("/settings/index/uuid").textValue())
                || description.path(index).at("/mappings/_routing/required").asBoolean())
            throw new IllegalArgumentException("WORKSPACE_TARGET_CHANGED");
        var ids = new HashSet<String>();
        var body = new StringBuilder();
        for (var item : changes) {
            if (!item.id.matches("[a-zA-Z0-9_-]{1,128}") || !ids.add(item.id) || item.sequence<0 || item.term<1
                    || !item.field.matches("[a-zA-Z][a-zA-Z0-9_]{0,62}") || item.value.length()>4096)
                throw new IllegalArgumentException("WORKSPACE_CHANGE_INVALID");
            body.append(Codec.JSON.writeValueAsString(Map.of("update",Map.of("_id",item.id,
                    "if_seq_no",item.sequence,"if_primary_term",item.term)))).append('\n');
            body.append(Codec.JSON.writeValueAsString(Map.of("doc",Map.of(item.field,item.value)))).append('\n');
        }
        var items = api.bulk("/"+index+"/_bulk",body.toString()).path("items");
        if (!items.isArray() || items.size()!=changes.size()) throw new IllegalStateException("WORKSPACE_OUTCOME_UNKNOWN");
        var receipts = new ArrayList<Receipt>();
        for (int i=0;i<items.size();i++) {
            var result = items.get(i).path("update");
            if (!index.equals(result.path("_index").textValue()) || !changes.get(i).id.equals(result.path("_id").textValue())
                    || !result.path("status").isInt()) throw new IllegalStateException("WORKSPACE_OUTCOME_UNKNOWN");
            receipts.add(new Receipt(i,result.get("status").intValue()));
        }
        return List.copyOf(receipts);
    }
}
