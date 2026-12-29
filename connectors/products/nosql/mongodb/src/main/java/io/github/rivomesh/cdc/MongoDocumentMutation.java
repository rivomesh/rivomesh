package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.mongodb.MongoWriteException;
import com.mongodb.WriteConcern;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Collation;
import com.mongodb.client.model.DeleteOptions;
import com.mongodb.client.model.ReplaceOptions;
import io.github.rivomesh.api.WorkspaceMutation;
import org.bson.*;
import org.bson.json.JsonMode;
import org.bson.json.JsonWriterSettings;
import org.bson.types.ObjectId;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.TimeUnit;

/** One versioned document per plan. The connection determines the database and credentials. */
public final class MongoDocumentMutation implements WorkspaceMutation.ScalarReplacement {
    private static final JsonWriterSettings FORMAT=JsonWriterSettings.builder().outputMode(JsonMode.EXTENDED).build();
    private static final Collation SIMPLE=Collation.builder().locale("simple").build();
    private static IllegalArgumentException invalid() { return new IllegalArgumentException("WORKSPACE_MUTATION_INVALID"); }

    @Override public Descriptor descriptor() {
        return new Descriptor("MONGODB","mutation.plan",1,View.JSON,Set.of(Action.UPDATE),1);
    }

    record Key(String collection,BsonValue id) {}
    static Key key(String resource) {
        String[] parts=resource.split("/",-1);
        if (parts.length!=2 || !MongoConnections.applicationCollection(parts[0])) throw invalid();
        if (parts[1].matches("[a-f0-9]{24}")) return new Key(parts[0],new BsonObjectId(new ObjectId(parts[1])));
        try {
            int id=Integer.parseInt(parts[1]);
            if (parts[1].equals(Integer.toString(id))) return new Key(parts[0],new BsonInt32(id));
        } catch (NumberFormatException ignored) {}
        throw invalid();
    }

    @Override public String resourceHandle(String resource) {
        key(resource);
        return "mongo-document-"+Codec.sha256(resource);
    }

    private static void checkFields(BsonValue value,int depth) {
        if (depth>24) throw invalid();
        switch(value.getBsonType()) {
            case DOCUMENT -> value.asDocument().forEach((name,child)->{
                if (name.startsWith("$") || name.contains(".") || name.indexOf(0)>=0) throw invalid();
                checkFields(child,depth+1);
            });
            case ARRAY -> value.asArray().forEach(child->checkFields(child,depth+1));
            case NULL, BOOLEAN, INT32, INT64, DOUBLE, DECIMAL128, DATE_TIME, OBJECT_ID, STRING, BINARY -> {}
            default -> throw invalid();
        }
    }

    private static BsonDocument parse(String raw) {
        if (raw==null || raw.length()>8192) throw invalid();
        if (raw.isEmpty()) return null;
        try {
            var json=Codec.JSON.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY).readTree(raw);
            if (!json.isObject()) throw invalid();
            var document=BsonDocument.parse(raw);
            checkFields(document,0);
            if (!json.equals(Codec.JSON.readTree(document.toJson(FORMAT)))
                    || !document.isInt64("version") || document.getInt64("version").getValue()<0
                    || !(document.isInt32("_id") || document.isObjectId("_id"))) throw invalid();
            return document;
        } catch (Exception error) { throw invalid(); }
    }

    private static Value value(String raw) {
        parse(raw);
        return new Value("JSON","BSON","UTF-8",Presence.VALUE,raw);
    }

    @Override public Value normalize(Value v) {
        if (v==null || !v.equals(value(v.text()))) throw invalid();
        return v;
    }

    private static String identity(MongoDatabase db,Key key) {
        var info=db.listCollections(BsonDocument.class).filter(new BsonDocument("name",new BsonString(key.collection())))
                .maxTime(4,TimeUnit.SECONDS).first();
        if (info==null || !"collection".equals(info.getString("type").getValue())
                || info.getDocument("options").containsKey("timeseries")
                || info.getDocument("options").getBoolean("capped",BsonBoolean.FALSE).getValue()) throw invalid();
        return HexFormat.of().formatHex(info.getDocument("info").getBinary("uuid").getData());
    }

    static String read(MongoDatabase db,Key key) {
        var doc=db.getCollection(key.collection(),BsonDocument.class)
                .find(new BsonDocument("_id",key.id())).collation(SIMPLE).maxTime(4,TimeUnit.SECONDS).first();
        if (doc==null) return "";
        if (!key.id().equals(doc.get("_id"))) throw invalid();
        return doc.toJson(FORMAT);
    }

    @Override public Item capture(Binding binding,String original,String replacement) {
        var key=key(binding.resource());
        var login=binding.login();
        var old=value(original);
        var next=value(replacement);
        if (!resourceHandle(binding.resource()).equals(binding.target().handle())) throw invalid();
        try (var client=MongoConnections.open(login.endpoint(),login.username(),login.credential(),8000)) {
            var db=client.getDatabase(MongoConnections.address(login.endpoint()).getDatabase());
            var uuid=identity(db,key);
            if (!original.equals(read(db,key))) throw invalid();
            var item=new Item(binding.target().handle(),uuid,Map.of("value",old),Map.of("value",next));
            assess(binding.target(),List.of(item));
            if (!replacement.isEmpty() && !key.id().equals(parse(replacement).get("_id"))) throw invalid();
            return item;
        }
    }

    @Override public Decision assess(Target target,List<Item> items) {
        if (!target.product().equals("MONGODB") || target.action()!=Action.UPDATE || items.size()!=1) throw invalid();
        var item=items.getFirst();
        if (!item.handle().equals(target.handle()) || !item.version().matches("[0-9a-f]{32}")
                || item.expected().size()!=1 || item.proposed().size()!=1) throw invalid();
        var old=parse(normalize(item.expected().get("value")).text());
        var next=parse(normalize(item.proposed().get("value")).text());
        if (old==null && next==null) throw invalid();
        if (next!=null) {
            if (old!=null && !old.get("_id").equals(next.get("_id"))) throw invalid();
            long version=old==null?0:old.getInt64("version").getValue();
            if (version==Long.MAX_VALUE || next.getInt64("version").getValue()!=version+1) throw invalid();
        }
        return new Decision(Set.of(Path.SUBMIT,Path.DIRECT),Set.of(),Instant.MAX);
    }

    @Override public Plan preview(String id,Target target,List<Item> items,Instant expiresAt) {
        assess(target,items);
        var item=items.getFirst();
        String op=item.expected().get("value").text().isEmpty()?"INSERT":
                item.proposed().get("value").text().isEmpty()?"DELETE":"REPLACE";
        return new Plan(id,target,items,Semantics.ATOMIC,op+" · MongoDB · 1",expiresAt);
    }

    @Override public void validateBinding(Binding binding,Plan plan) {
        if (!resourceHandle(binding.resource()).equals(binding.target().handle())
                || !plan.equals(preview(plan.id(),binding.target(),plan.items(),plan.expiresAt()))) throw invalid();
        var key=key(binding.resource());
        var item=plan.items().getFirst();
        for (var side:List.of(item.expected(),item.proposed())) {
            var doc=parse(side.get("value").text());
            if (doc!=null && !key.id().equals(doc.get("_id"))) throw invalid();
        }
    }

    @Override public Receipt dispatch(Binding binding,Plan plan,String requestId,String node) {
        validateBinding(binding,plan);
        var login=binding.login();
        var key=key(binding.resource());
        var item=plan.items().getFirst();
        String before=item.expected().get("value").text();
        var old=parse(before);
        var next=parse(item.proposed().get("value").text());
        State state=State.REJECTED;
        boolean sent=false;
        try (var client=MongoConnections.open(login.endpoint(),login.username(),login.credential(),8000)) {
            var db=client.getDatabase(MongoConnections.address(login.endpoint()).getDatabase());
            var docs=db.getCollection(key.collection(),BsonDocument.class).withWriteConcern(WriteConcern.MAJORITY);
            if (item.version().equals(identity(db,key)) && before.equals(read(db,key)) && Instant.now().isBefore(plan.expiresAt())) {
                sent=true;
                boolean applied;
                if (old==null) {
                    applied=docs.insertOne(next).wasAcknowledged();
                } else {
                    var filter=new BsonDocument("_id",key.id())
                            .append("version",new BsonDocument("$type",new BsonString("long")).append("$eq",old.get("version")))
                            .append("$expr",new BsonDocument("$eq",new BsonArray(List.of(new BsonString("$$ROOT"),new BsonDocument("$literal",old)))));
                    applied=next==null ? docs.deleteOne(filter,new DeleteOptions().collation(SIMPLE)).getDeletedCount()==1
                            :docs.replaceOne(filter,next,new ReplaceOptions().collation(SIMPLE)).getModifiedCount()==1;
                }
                if (applied) state=State.APPLIED;
            }
        } catch (MongoWriteException rejected) {
            state=State.REJECTED;
        } catch (RuntimeException uncertain) {
            if (sent) state=State.UNKNOWN;
        }
        var result=new Result(item.handle(),state,state==State.APPLIED?1L:null,state.name());
        return new Receipt(requestId,plan.id(),node,null,List.of(result),Instant.now());
    }
}
