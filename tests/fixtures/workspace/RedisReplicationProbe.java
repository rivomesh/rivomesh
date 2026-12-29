package io.github.rivomesh.cdc;

import java.io.*;
import java.nio.file.*;
import java.util.*;

public class RedisReplicationProbe {
    public static void main(String[] args)throws Exception{
        var cursor=new RedisReplicationStream.Cursor(args[0],Long.parseLong(args[1]),0);
        byte[] snapshot=Files.readAllBytes(Path.of(args[2]));
        var rows=RedisStringRdb.read(snapshot);
        if(rows.size()!=3)throw new AssertionError();
        for(var row:rows){
            String key=new String(row.key(),java.nio.charset.StandardCharsets.UTF_8);
            String expected=Map.of("sample","baseline","compressed","abc".repeat(400),"number","-123456").get(key);
            if(row.database()!=0||!expected.equals(new String(row.value(),java.nio.charset.StandardCharsets.UTF_8))
                ||(row.expiresAt()!=null)!=key.equals("compressed"))throw new AssertionError();
        }
        snapshot[snapshot.length-1]^=1;
        try{
            RedisStringRdb.read(snapshot);
            throw new AssertionError("Corrupt checksum accepted");
        }catch(IOException expected){}
        for(int i=3;i<args.length;i++){
            byte[] bytes=Files.readAllBytes(Path.of(args[i]));
            var reader=new RedisReplicationStream(new ByteArrayInputStream(bytes),cursor,10);
            var commit=reader.next();
            String names=String.join(",",commit.commands().stream().map(RedisReplicationStream.Command::name).toList());
            if(!List.of("SET","DEL","SET,SET","PEXPIREAT","DEL").get(i-3).equals(names)
                ||commit.cursor().nextByte()!=cursor.nextByte()+bytes.length)throw new AssertionError();
            try{
                new RedisReplicationStream(new ByteArrayInputStream(bytes,0,bytes.length-1),cursor,10).next();
                throw new AssertionError("Partial command acknowledged");
            }catch(EOFException expected){}
            cursor=commit.cursor();
        }
        if(args.length!=8)throw new AssertionError();
        System.out.println("PASS Java Redis stream offsets, complete commits, truncated frame rejection");
    }
}
