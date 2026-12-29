package io.github.rivomesh;

import io.github.rivomesh.api.NativeMessage;
import io.github.rivomesh.api.NativeMessage.*;
import io.github.rivomesh.cdc.Codec;
import com.fasterxml.jackson.databind.DeserializationFeature;
import java.sql.*;
import java.time.Instant;
import java.util.List;
import static java.nio.charset.StandardCharsets.UTF_8;

/** Explicit event envelope and immutable inbox. The caller owns the PostgreSQL transaction. */
public final class PostgresqlMessageArchive {
    private PostgresqlMessageArchive(){}
    public static NativeMessage envelope(String database,String relation,String cursor,int partition,
                                          byte[] key,String event,Instant instant)throws Exception{
        var json=Codec.JSON.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS,
            DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY).readTree(event);
        if(json==null||!json.isObject()||!json.hasNonNull("op")||partition<0)throw new IllegalArgumentException("MESSAGE_EVENT_INVALID");
        var body=Codec.JSON.createObjectNode();
        body.put("version",1).put("database",database).put("relation",relation).put("cursor",cursor);
        // Preserve the PostgreSQL numeric spelling, including scale beyond a Java double.
        body.putRawValue("event",new com.fasterxml.jackson.databind.util.RawValue(event));
        return new NativeMessage(1,database+"/"+relation,cursor,key==null?null:Octets.of(key),
            Octets.of(Codec.encode(body).getBytes(UTF_8)),List.of(),List.of(),null,instant.toString(),null,
            new Delivery(Contract.ENVELOPE,"partition:"+partition,"record","broker","at-least-once",null));
    }
    public static void prepare(Connection db)throws SQLException{
        try(var q=db.createStatement()){
            q.execute("CREATE TABLE IF NOT EXISTS rm_original_message(origin text,position_id text,original bytea NOT NULL,PRIMARY KEY(origin,position_id))");
        }
    }
    public static void store(Connection db,NativeMessage m)throws SQLException{
        byte[] image=Codec.encode(m).getBytes(UTF_8);
        try(var q=db.prepareStatement("INSERT INTO rm_original_message VALUES(?,?,?) ON CONFLICT DO NOTHING")){
            q.setString(1,m.sourceId());q.setString(2,m.cursor());q.setBytes(3,image);
            if(q.executeUpdate()==1)return;
        }
        try(var q=db.prepareStatement("SELECT original FROM rm_original_message WHERE origin=? AND position_id=?")){
            q.setString(1,m.sourceId());q.setString(2,m.cursor());
            try(var rows=q.executeQuery()){
                if(!rows.next()||!java.util.Arrays.equals(rows.getBytes(1),image))
                    throw new IllegalStateException("MESSAGE_CURSOR_CONFLICT");
            }
        }
    }
}
