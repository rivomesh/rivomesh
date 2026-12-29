package io.github.rivomesh;

import io.github.rivomesh.api.*;
import io.github.rivomesh.api.NativeSnapshotProvider.*;
import io.github.rivomesh.cdc.*;
import java.sql.*;
import java.util.*;
import java.util.concurrent.*;

public final class DmArchiveProbe {
    public static void main(String[] args)throws Exception{
        String url="jdbc:dm://127.0.0.1:"+Integer.parseInt(args[0]);
        Class.forName("dm.jdbc.driver.DmDriver");
        var login=new Login(url,"SYSDBA","Sync@Test123",(d,u,n,p,o)->DriverManager.getConnection(u,n,p));
        String database;
        try(var db=DriverManager.getConnection(url,login.username(),login.credential());
            var s=db.createStatement();var rows=s.executeQuery("SELECT SYS_CONTEXT('USERENV','DB_NAME'), MIN(ARCH_SEQ) FROM V$ARCH_FILE WHERE STATUS='INACTIVE'")){
            if(!rows.next())throw new AssertionError();
            database=rows.getString(1);
            if(args.length==3)java.nio.file.Files.writeString(java.nio.file.Path.of(args[2]),database+" "+rows.getLong(2));
            System.setProperty("rivomesh.dm.probe.firstArchive",rows.getString(2));
        }
        System.setProperty("rivomesh.dm.probe.baselineCommit",args[1]);
        var settings=new SourceSettings(login,"probe",null,List.of("SYSDBA"),Map.of("SYSDBA",List.of("RM_LOG_PROBE")));
        var ctx=new CaptureProvider.Context(settings,"fixture",10,database);
        var provider=new DmSnapshotProvider();
        SourcePosition saved;
        try(var src=provider.openCapture("DM_LOGMNR_V1",ctx);var snap=src.snapshot(src.discover().getFirst())){
            if(!snap.next(1).equals(List.of(List.of(Cell.value("1"),Cell.value("first")))))throw new AssertionError();
            var queue=new LinkedBlockingQueue<SourceTransaction>();
            try(var stream=src.stream(snap.baseline(),queue::add)){
                var tx=queue.poll(6,TimeUnit.SECONDS);
                stream.check();
                if(tx==null||!"changed".equals(tx.changes.getFirst().after.getLast().value))throw new AssertionError();
                saved=tx.position;
            }
        }
        try(var src=provider.openCapture("DM_LOGMNR_V1",ctx)){
            var queue=new LinkedBlockingQueue<SourceTransaction>();
            try(var stream=src.stream(saved,queue::add)){
                var tx=queue.poll(6,TimeUnit.SECONDS);
                stream.check();
                if(tx==null||tx.changes.getFirst().operation!=Change.Operation.DELETE||
                        !"changed".equals(tx.changes.getFirst().before.getLast().value))throw new AssertionError();
            }
            var corrupt=new TreeMap<>(saved.getPayload());
            corrupt.put("prefix","0".repeat(64));
            try{
                src.validateFailover(new SourcePosition(1,"DM","probe",corrupt),List.of());
                throw new AssertionError("corrupt prefix accepted");
            }catch(IllegalStateException e){if(!"DM_LOGMNR_BOUNDARY".equals(e.getMessage()))throw e;}
        }
        System.out.println("PASS DM8 native archive snapshot rollback update SCN resume delete and corrupt prefix refusal");
    }
}
