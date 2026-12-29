package io.github.rivomesh.cdc;

import com.mongodb.client.MongoDatabase;
import org.bson.Document;
import java.util.List;

/** Scalar, versioned documents only. No operator, filter, pipeline or upsert from a user. */
final class MongoWorkspaceChange {
    private MongoWorkspaceChange() {}

    static boolean replace(MongoDatabase db, String collection, int id, long version, String field, String value) {
        if (!MongoConnections.applicationCollection(collection) || !field.matches("[a-zA-Z][a-zA-Z0-9_]{0,62}")
                || field.equals("version") || version<0 || version==Long.MAX_VALUE || value.length()>16384)
            throw new IllegalArgumentException("WORKSPACE_CHANGE_INVALID");
        var filter = new Document("_id",id).append("version",version).append("$expr",new Document("$and",List.of(
                type("_id","int"), type("version","long"), type(field,"string"))));
        var patch = new Document("$set",new Document(field,value)).append("$inc",new Document("version",1L));
        var result = db.getCollection(collection).withWriteConcern(com.mongodb.WriteConcern.MAJORITY)
                .updateOne(filter,patch);
        return result.getMatchedCount()==1 && result.getModifiedCount()==1;
    }

    private static Document type(String field, String type) {
        return new Document("$eq",List.of(new Document("$type","$"+field),type));
    }
}
