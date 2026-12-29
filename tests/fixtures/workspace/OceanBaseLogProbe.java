package io.github.rivomesh;

import io.github.rivomesh.api.*;
import io.github.rivomesh.api.NativeSnapshotProvider.*;
import io.github.rivomesh.cdc.*;
import java.nio.file.*;
import java.sql.*;
import java.util.*;
import java.util.concurrent.*;

public class OceanBaseLogProbe {
    static void require(boolean ok){if(!ok)throw new AssertionError();}
    public static void main(String[] args)throws Exception{
        int port=Integer.parseInt(args[0]);
        var login=new Login("jdbc:mysql://127.0.0.1:"+port+"/grid?sslMode=DISABLED","obreader@test",System.getenv("OB_READER"),
                (d,url,u,p,opts)->DriverManager.getConnection(url,u,p));
        var settings=new SourceSettings(login,"sample","4.4",List.of("grid"),Map.of("grid",List.of("events")));
        var context=new CaptureProvider.Context(settings,"journal",20);
        var provider=new MysqlSourceProvider().compatibleSnapshot("OCEANBASE");
        String prefix="rivomesh.obcdc.sample.";
        System.setProperty(prefix+"tenant","test");
        System.setProperty(prefix+"tenantId",args[2]);
        System.setProperty(prefix+"serverUuid",args[3]);
        System.setProperty(prefix+"directory",Path.of(args[1]).toRealPath().toString());
        System.setProperty(prefix+"epoch","test-run");
        Path file=Path.of(args[1],"events");
        var frames=Files.readAllLines(file.resolveSibling("frames"));
        // Earlier probe builds appended unused database/table placeholders to boundaries.
        frames.replaceAll(line -> line.replaceFirst("^(EVENT [67] [0-9]+ [0-9]+)(?: +(?:- *)?){0,2}$","$1"));
        Files.write(file,frames.subList(0,4));
        var received=new LinkedBlockingQueue<SourceTransaction>();
        SourcePosition saved;
        try(var source=provider.openCapture("OBCDC_V1",context);
            var snapshot=source.snapshot(source.discover().getFirst())){
            source.validateFailover(null,List.of());
            var rows=snapshot.next(10);
            require(rows.size()==2 && rows.getFirst().getLast().value.equals("first"));
            try(var tail=source.stream(snapshot.baseline(),received::add)){
                Files.write(file,frames.subList(4,7),StandardOpenOption.APPEND);
                require(received.poll(1200,TimeUnit.MILLISECONDS)==null);
                tail.check();
                Files.write(file,frames.subList(7,8),StandardOpenOption.APPEND);
                var change=received.poll(10,TimeUnit.SECONDS);
                tail.check();
                require(change!=null && change.changes.size()==2 && source.includes(change.position,change.id));
                saved=change.position;
            }
        }
        Files.write(file,frames.subList(8,11),StandardOpenOption.APPEND);
        try(var source=provider.openCapture("OBCDC_V1",context)){
            try(var tail=source.stream(saved,received::add)){
                var last=received.poll(10,TimeUnit.SECONDS);
                tail.check();
                require(last!=null && last.changes.size()==1 && last.position.equals(source.position()));
            }
            require(received.isEmpty());
            var damaged=new ArrayList<>(frames.subList(0,11));
            int update=0;
            while(update<damaged.size() && !damaged.get(update).startsWith("EVENT 1 ")) update++;
            var tokens=damaged.get(update).split(" ");
            require(tokens.length==12 && tokens[6].equals("2"));
            damaged.set(update,String.join(" ",Arrays.copyOf(tokens,6))+" 0 "+
                    String.join(" ",Arrays.copyOfRange(tokens,9,tokens.length)));
            Files.write(file,damaged);
            try{source.position();throw new AssertionError();}
            catch(IllegalArgumentException expected){require("OB_INCOMPLETE_IMAGE".equals(expected.getMessage()));}
            System.out.println("PASS OceanBase incomplete UPDATE before image rejected");
            Files.write(file,frames.subList(0,11));
            Files.writeString(file,Files.readString(file).replace("6669727374","6669727375"));
            try{source.validateFailover(null,List.of(saved));throw new AssertionError();}
            catch(IllegalStateException expected){require("OBCDC_BOUNDARY".equals(expected.getMessage()));}
            try{source.checkTopology(saved,List.of());throw new AssertionError();}
            catch(IllegalStateException expected){require("OBCDC_BOUNDARY".equals(expected.getMessage()));}
        }
        System.out.println("PASS OceanBase capture SCN snapshot, partial commit, restart and prefix rejection");
    }
}
