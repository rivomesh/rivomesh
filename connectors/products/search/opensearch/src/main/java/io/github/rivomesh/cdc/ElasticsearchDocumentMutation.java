package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.WorkspaceMutation;
import java.time.Instant;
import java.util.*;

/** One document per reviewed plan. Never dispatch an arbitrary HTTP request. */
public final class ElasticsearchDocumentMutation implements WorkspaceMutation.ScalarReplacement {
    private static IllegalArgumentException invalid() { return new IllegalArgumentException("WORKSPACE_MUTATION_INVALID"); }

    @Override public Descriptor descriptor() {
        return new Descriptor("ELASTICSEARCH","mutation.plan",1,View.JSON,Set.of(Action.UPDATE),1);
    }

    @Override public String resourceHandle(String resource) {
        var parts=resource.split("/",-1);
        if (parts.length!=2 || !OpenSearchHttp.index(parts[0]) || parts[0].startsWith("rm_feed_")
                || !parts[1].matches("[A-Za-z0-9_-]{1,128}")) throw invalid();
        try {
            var hash=java.security.MessageDigest.getInstance("SHA-256");
            return "es-document-"+HexFormat.of().formatHex(hash.digest(resource.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
        } catch(java.security.NoSuchAlgorithmException impossible) { throw new IllegalStateException(impossible); }
    }

    @Override public Value normalize(Value value) {
        if (!value.equals(text(value.text()))) throw invalid();
        return value;
    }

    private static Value text(String raw) {
        if(raw==null || raw.length()>8192) throw invalid();
        if(!raw.isEmpty()) try {
            var data=Codec.JSON.reader().with(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .with(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                    .with(com.fasterxml.jackson.databind.DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS).readTree(raw);
            if(!data.isObject()) throw invalid();
        } catch(java.io.IOException ex) { throw invalid(); }
        return new Value("JSON","document","UTF-8",Presence.VALUE,raw);
    }

    private OpenSearchHttp client(Binding binding) {
        var login=binding.login();
        return new OpenSearchHttp(login.endpoint(),login.username(),login.credential(),true);
    }

    private String check(OpenSearchHttp api,String index) throws Exception {
        api.checkWorkspace();
        var metadata=api.json("GET","/"+index,null);
        var uuid=metadata.path(index).at("/settings/index/uuid").asText();
        if(metadata.size()!=1 || !uuid.matches("[A-Za-z0-9_-]{20,32}")
                || metadata.path(index).at("/mappings/_routing/required").asBoolean()) throw invalid();
        return uuid;
    }

    @Override public Item capture(Binding binding,String original,String replacement) throws Exception {
        var handle=resourceHandle(binding.resource());
        if(!binding.target().handle().equals(handle) || original.equals(replacement)) throw invalid();
        var after=text(replacement);
        var api=client(binding);
        String index=binding.resource().split("/")[0];
        String uuid=check(api,index);
        String id=binding.resource().split("/")[1];
        var current=api.request("GET","/"+index+"/_doc/"+id,null,200,404);
        var doc=current.body();
        if(!index.equals(doc.path("_index").asText()) || !id.equals(doc.path("_id").asText())
                || !doc.path("found").isBoolean() || doc.path("found").asBoolean()!=(current.status()==200)
                || doc.has("_routing")) throw invalid();
        String stamp=uuid+":absent";
        if(current.status()==200) {
            if(!doc.path("_source").isObject() || !doc.path("_source").toString().equals(original)
                    || !doc.path("_seq_no").isIntegralNumber() || !doc.path("_primary_term").isIntegralNumber()) throw invalid();
            stamp=uuid+":"+doc.get("_seq_no")+":"+doc.get("_primary_term");
        } else if(!original.isEmpty()) throw invalid();
        return new Item(handle,stamp,Map.of("value",text(original)),Map.of("value",after));
    }

    @Override public Decision assess(Target target,List<Item> items) {
        if(!target.product().equals("ELASTICSEARCH") || target.action()!=Action.UPDATE || items.size()!=1) throw invalid();
        var item=items.getFirst();
        if(!target.handle().equals(item.handle()) || !item.version().matches("[A-Za-z0-9_-]{20,32}:(absent|[0-9]+:[1-9][0-9]*)")) throw invalid();
        var before=normalize(item.expected().get("value"));
        var after=normalize(item.proposed().get("value"));
        if(before.equals(after) || before.text().isEmpty()!=item.version().endsWith(":absent")) throw invalid();
        return new Decision(Set.of(Path.SUBMIT,Path.DIRECT),Set.of(),Instant.MAX);
    }

    @Override public Plan preview(String id,Target target,List<Item> items,Instant expiresAt) {
        assess(target,items);
        var item=items.getFirst();
        var op=item.version().endsWith(":absent")?"CREATE":item.proposed().get("value").text().isEmpty()?"DELETE":"REPLACE";
        return new Plan(id,target,items,Semantics.ATOMIC,op+" document · "+item.version(),expiresAt);
    }

    @Override public void validateBinding(Binding binding,Plan plan) {
        if(!resourceHandle(binding.resource()).equals(binding.target().handle())
                || !plan.equals(preview(plan.id(),binding.target(),plan.items(),plan.expiresAt()))) throw invalid();
    }

    @Override public Receipt dispatch(Binding binding,Plan plan,String requestId,String node) throws Exception {
        validateBinding(binding,plan);
        var api=client(binding);
        var key=binding.resource().split("/");
        var item=plan.items().getFirst();
        var stamp=item.version().split(":");
        if(!stamp[0].equals(check(api,key[0])) || !Instant.now().isBefore(plan.expiresAt())) throw invalid();
        var source=item.proposed().get("value").text();
        boolean create=stamp.length==2, delete=source.isEmpty();
        var path="/"+key[0]+(create?"/_create/":"/_doc/")+key[1]+"?refresh=wait_for"
                +(create?"":"&if_seq_no="+stamp[1]+"&if_primary_term="+stamp[2]);
        JsonNode body=delete?null:Codec.JSON.reader().with(com.fasterxml.jackson.databind.DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS).readTree(source);
        Result result;
        try {
            var reply=api.request(delete?"DELETE":"PUT",path,body,200,201,400,403,404,409);
            var response=reply.body();
            if(reply.status()>=400) result=new Result(item.handle(),State.REJECTED,null,"DOCUMENT_REJECTED");
            else if(key[0].equals(response.path("_index").asText()) && key[1].equals(response.path("_id").asText())
                    && (create?"created":delete?"deleted":"updated").equals(response.path("result").asText())
                    && stamp[0].equals(check(api,key[0]))) result=new Result(item.handle(),State.APPLIED,1L,"APPLIED");
            else throw invalid();
        } catch(Exception uncertain) {
            if(uncertain instanceof InterruptedException)Thread.currentThread().interrupt();
            result=new Result(item.handle(),State.UNKNOWN,null,"DOCUMENT_OUTCOME_UNKNOWN");
        }
        return new Receipt(requestId,plan.id(),node,null,List.of(result),Instant.now());
    }
}
