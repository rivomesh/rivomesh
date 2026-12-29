package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.*;

/** Only the portable index definition. Do not forward cluster, security or version settings. */
record SearchDefinition(JsonNode mappings, JsonNode analysis, List<String> aliases) {
    static final String KEY="search.definition.v1";

    static SearchDefinition read(JsonNode index) {
        var mappings=index.path("mappings");
        if (!mappings.isObject() || mappings.path("_meta").has("rivomesh_owner")
                || !mappings.findValues("script").isEmpty() || mappings.has("runtime")) throw changed();
        var analysis=index.path("settings").path("index").path("analysis");
        var names=new ArrayList<String>();
        for (var alias:index.path("aliases").properties()) {
            if (!OpenSearchHttp.index(alias.getKey()) || !alias.getValue().isEmpty()) throw changed();
            names.add(alias.getKey());
        }
        Collections.sort(names);
        return new SearchDefinition(mappings,analysis.isMissingNode()?null:analysis,names);
    }
    static SearchDefinition from(TableSchema schema) throws Exception {
        var raw=schema.properties.get(KEY);
        return raw==null?null:Codec.JSON.readValue(raw,SearchDefinition.class);
    }
    boolean routed() { return mappings.path("_routing").path("required").asBoolean(false); }
    static String key(boolean required,String id,String routing) {
        if (required!=(routing!=null) || routing!=null && routing.isEmpty()) throw changed();
        return required?Codec.encode(List.of(id,routing)):id;
    }
    static Map<String,String> identity(SearchDefinition spec,String key) throws Exception {
        if (spec==null || !spec.routed()) return Map.of("_id",key);
        var parts=Codec.JSON.readTree(key);
        if (!parts.isArray() || parts.size()!=2 || !parts.get(0).isTextual() || !parts.get(1).isTextual()
                || parts.get(0).asText().isEmpty() || parts.get(1).asText().isEmpty()) throw changed();
        return Map.of("_id",parts.get(0).asText(),"routing",parts.get(1).asText());
    }
    Object create(String owner) {
        ObjectNode mapping=mappings.deepCopy();
        mapping.withObject("/_meta").put("rivomesh_owner",owner);
        var settings=Codec.JSON.createObjectNode().put("number_of_shards",1).put("number_of_replicas",0);
        if (analysis!=null) settings.set("analysis",analysis);
        return Map.of("settings",settings,"mappings",mapping);
    }
    void verify(JsonNode actual) {
        ObjectNode observed=actual.path("mappings").require().deepCopy();
        var meta=observed.withObject("/_meta");
        meta.remove("rivomesh_owner");
        if (meta.isEmpty() && !mappings.has("_meta")) observed.remove("_meta");
        if (!mappings.equals(observed) || !Objects.equals(analysis,actual.path("settings").path("index").get("analysis")))
            throw changed();
    }
    static IllegalStateException changed() { return new IllegalStateException("SEARCH_NATIVE_DEFINITION_CHANGED"); }
}
