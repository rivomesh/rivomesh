package io.github.rivomesh.cdc;

import com.mongodb.client.MongoCollection;
import java.util.*;
import org.bson.*;
import org.bson.codecs.BsonDocumentCodec;

/** Preserve BSON when an ordinary object would be interpreted as an Extended JSON scalar. */
public final class MongoNativeDocument {
    private static final String ORIGINAL="bson:v1:";
    private MongoNativeDocument() {}

    private static byte[] bytes(BsonDocument data) {
        var buffer=new RawBsonDocument(data,new BsonDocumentCodec()).getByteBuffer();
        try {
            byte[] bytes=new byte[buffer.remaining()];
            buffer.get(bytes);
            return bytes;
        } finally { buffer.release(); }
    }

    public static String encode(BsonDocument data,String canonical) {
        byte[] original=bytes(data);
        try {
            if (Arrays.equals(original,bytes(BsonDocument.parse(canonical)))) return canonical;
        } catch (RuntimeException ambiguous) {
            // A literal marker is a valid BSON document even if it isn't valid Extended JSON.
        }
        return ORIGINAL+Base64.getEncoder().encodeToString(original);
    }

    static BsonDocument read(List<Cell> row) {
        var value=row.get(1).value;
        var document=value.startsWith(ORIGINAL)
                ? new RawBsonDocument(Base64.getDecoder().decode(value.substring(ORIGINAL.length()))).decode(new BsonDocumentCodec())
                : BsonDocument.parse(value);
        if (!io.github.rivomesh.MongoSnapshotSource.documentKey(document.get("_id")).equals(row.getFirst().value))
            throw new IllegalArgumentException("MONGODB_TARGET_DOCUMENT_KEY_CHANGED");
        return document;
    }

    static boolean matches(TableSchema schema) {
        return "MONGODB".equals(schema.sourceEngine) && schema.columns.size()==2
                && schema.column("document_key")==0 && schema.column("document")==1;
    }

    public static List<String> indexes(MongoCollection<BsonDocument> collection) {
        var result=new ArrayList<String>();
        for (var index:collection.listIndexes(BsonDocument.class)) {
            if (index.getString("name").getValue().equals("_id_")) continue;
            index.remove("v");index.remove("ns");
            if (!Set.of("key","name","unique","sparse").containsAll(index.keySet())
                    || index.getDocument("key").values().stream().anyMatch(n -> !n.isInt32() || Math.abs(n.asInt32().getValue())!=1))
                throw new IllegalStateException("MONGODB_NATIVE_INDEX_UNSUPPORTED");
            result.add(index.toJson());
        }
        return result.stream().sorted().toList();
    }
}
