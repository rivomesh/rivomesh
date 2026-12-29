package io.github.rivomesh.api;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** One reviewed UTF-8 publication with a provider-owned position and destination. */
public abstract class TextStreamPublication implements WorkspaceMutation.Publication {
    protected abstract boolean validStream(String name);
    protected abstract boolean validSelector(String name);
    protected abstract void checkPosition(String version);
    protected abstract String command(Item item);
    protected abstract String position(Binding binding, String selector) throws Exception;

    protected abstract String product();

    @Override public Descriptor descriptor() {
        return new Descriptor(product(),"mutation.plan",1,View.STREAM,Set.of(Action.PUBLISH),1);
    }

    @Override public String resourceHandle(String resource) {
        if (!validStream(resource)) throw invalid();
        return "stream-"+io.github.rivomesh.cdc.Codec.sha256(resource.getBytes(StandardCharsets.UTF_8));
    }

    @Override public Value normalize(Value value) {
        if (value.presence()!=Presence.VALUE || !"TEXT".equals(value.logicalType())
                || !"UTF-8".equals(value.encoding()) || !Set.of("field","payload").contains(value.nativeType())
                || value.text().length()>6000 || !StandardCharsets.UTF_8.newEncoder().canEncode(value.text())
                || value.text().getBytes(StandardCharsets.UTF_8).length>6000
                || "field".equals(value.nativeType()) && !validSelector(value.text()))
            throw invalid();
        return value;
    }

    @Override public Item capture(Binding binding,String field,String payload) throws Exception {
        var name=normalize(new Value("TEXT","field","UTF-8",Presence.VALUE,field));
        var body=normalize(new Value("TEXT","payload","UTF-8",Presence.VALUE,payload));
        return new Item(binding.target().handle(),position(binding,field),Map.of("value",name),Map.of("value",body));
    }

    @Override public Decision assess(Target target,List<Item> items) {
        if (!product().equals(target.product()) || target.action()!=Action.PUBLISH
                || !"STREAM_PUBLISH_V1".equals(target.schemaRevision()) || items.size()!=1) throw invalid();
        var item=items.getFirst();
        if (!item.handle().equals(target.handle()) || !item.expected().keySet().equals(Set.of("value"))
                || !item.proposed().keySet().equals(Set.of("value"))
                || !"field".equals(normalize(item.expected().get("value")).nativeType())
                || !"payload".equals(normalize(item.proposed().get("value")).nativeType())) throw invalid();
        checkPosition(item.version());
        return new Decision(Set.of(Path.SUBMIT,Path.DIRECT),Set.of(),Instant.MAX);
    }

    @Override public Plan preview(String id,Target target,List<Item> items,Instant expiry) {
        assess(target,items);
        return new Plan(id,target,items,Semantics.ATOMIC,
                command(items.getFirst()),expiry);
    }

    @Override public void validateBinding(Binding binding,Plan plan) {
        if (!binding.target().equals(plan.target()) || !resourceHandle(binding.resource()).equals(plan.target().handle())
                || !plan.equals(preview(plan.id(),plan.target(),plan.items(),plan.expiresAt()))) throw invalid();
    }

    protected static IllegalArgumentException invalid() {
        return new IllegalArgumentException("WORKSPACE_MUTATION_INVALID");
    }
}
