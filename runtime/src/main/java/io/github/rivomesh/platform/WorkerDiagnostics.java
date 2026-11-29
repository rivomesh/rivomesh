package io.github.rivomesh.platform;

import io.github.rivomesh.cdc.PipelineFailure.Phase;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

final class WorkerDiagnostics {
    /** One read budget per execution Agent, shared by its management entry points. */
    static final class ReadBudget {
        private static final long INTERVAL=TimeUnit.MILLISECONDS.toNanos(125);
        private static final long MAX_WAIT=(16-1)*INTERVAL;
        private long availableAfter;
        private boolean started;

        boolean take(long now){
            if(!started||now-availableAfter>=0){
                availableAfter=now;
                started=true;
            }
            if(availableAfter-now>MAX_WAIT)return false;
            availableAfter+=INTERVAL;
            return true;
        }
    }

    enum Event {
        CAPTURE_READY, CAPTURE_FAILURE, RETRY, WORKER_EXITED, WORKER_START_FAILED, WORKER_RESTARTING,
        BACKPRESSURE, BACKPRESSURE_CLEARED,
        TARGET_PAUSED, TARGET_RETRYING, TARGET_RETRY_CLEARED;

        boolean target(){return this==TARGET_PAUSED||this==TARGET_RETRYING||this==TARGET_RETRY_CLEARED;}
    }

    private static final int SEGMENT_BYTES=64*1024;
    private static final String EVENT_ID="[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}";
    private static final String SUBSCRIPTION_ID="[A-Za-z0-9][A-Za-z0-9._-]{0,127}";
    private static final Pattern TARGET_FAILURE=Pattern.compile(
            "(TARGET_PAUSED|TARGET_RETRYING) ("+SUBSCRIPTION_ID+") [A-Z][A-Z0-9_]{0,127}");
    private static final Pattern TARGET_RECOVERY=Pattern.compile("(TARGET_RETRY_CLEARED) ("+SUBSCRIPTION_ID+")");

    private WorkerDiagnostics(){}

    static Instant validatePage(String cursor,int limit,String subscription,String category,String since){
        if(cursor==null||(!cursor.isEmpty()&&!cursor.matches(EVENT_ID))||limit<1||limit>25
                ||subscription!=null&&!subscription.matches(SUBSCRIPTION_ID))
            throw new IllegalArgumentException("DIAGNOSTICS_PAGE_INVALID");
        try {
            if(category!=null) {
                if(subscription==null)Phase.valueOf(category);
                else if(!Event.valueOf(category).target())throw new IllegalArgumentException();
            }
            return since==null?null:Instant.parse(since);
        } catch(IllegalArgumentException|DateTimeParseException invalid) {
            throw new IllegalArgumentException("DIAGNOSTICS_PAGE_INVALID");
        }
    }

    static synchronized void append(Path rawLog,Event event,Phase phase)throws IOException{
        append(rawLog,event,phase==null?"-":phase.name());
    }

    static synchronized void captureFailure(Path rawLog, Phase phase, String code) throws IOException {
        String detail = phase.name();
        if (captureCode(code)) detail += " " + code;
        append(rawLog, Event.CAPTURE_FAILURE, detail);
    }

    private static boolean captureCode(String code) {
        return "SOURCE_AUTHENTICATION_FAILED".equals(code);
    }

    static void supervisorEvent(Path rawLog, Event event, Integer exitCode) {
        try {
            appendSupervisor(rawLog, event, exitCode);
        } catch (IOException unavailable) {
            // A diagnostic write must not prevent normal execution or recovery.
        }
    }

    private static synchronized void appendSupervisor(Path rawLog, Event event, Integer exitCode) throws IOException {
        append(rawLog, event, exitCode == null ? "-" : Integer.toString(exitCode));
    }

    static synchronized void observeTarget(Path rawLog,String message)throws IOException{
        Matcher fields=message.startsWith("TARGET_RETRY_CLEARED ")
                ?TARGET_RECOVERY.matcher(message):TARGET_FAILURE.matcher(message);
        if(fields.matches())append(rawLog,Event.valueOf(fields.group(1)),fields.group(2));
    }

    private static void append(Path rawLog,Event event,String detail)throws IOException{
        byte[] line=(UUID.randomUUID()+" "+Instant.now()+" "+event.name()+" "+detail+"\n")
                .getBytes(StandardCharsets.US_ASCII);
        Path current=segment(rawLog,event.target(),false);
        if(Files.isRegularFile(current,LinkOption.NOFOLLOW_LINKS)&&Files.size(current)+line.length>SEGMENT_BYTES)
            Files.move(current,segment(rawLog,event.target(),true),StandardCopyOption.REPLACE_EXISTING);
        try(OutputStream out=Files.newOutputStream(current,StandardOpenOption.CREATE,StandardOpenOption.APPEND,
                LinkOption.NOFOLLOW_LINKS)){
            PrivateFiles.ownerOnly(current);
            out.write(line);
        }
    }

    static synchronized Map<String,Object> page(Path rawLog,String cursor,int limit,String subscription)throws IOException{
        return page(rawLog,cursor,limit,subscription,null,null);
    }

    static synchronized Map<String,Object> page(Path rawLog,String cursor,int limit,String subscription,
                                               String category,String since)throws IOException{
        Instant earliest=validatePage(cursor,limit,subscription,category,since);
        List<Map<String,String>> events=new ArrayList<>();
        read(segment(rawLog,subscription!=null,true),subscription,events);
        read(segment(rawLog,subscription!=null,false),subscription,events);
        Collections.reverse(events);
        int start=0;
        if(!cursor.isEmpty()){
            while(start<events.size()&&!cursor.equals(events.get(start).get("id")))start++;
            if(start==events.size())throw new TaskService.Conflict("DIAGNOSTICS_CURSOR_EXPIRED");
            start++;
        }
        String categoryField=subscription==null?"phase":"event";
        List<Map<String,String>> matches=events.stream().skip(start)
                .filter(event->category==null||category.equals(event.get(categoryField)))
                .filter(event->earliest==null||!Instant.parse(event.get("at")).isBefore(earliest))
                .limit(limit+1L).toList();
        int end=Math.min(limit,matches.size());
        Map<String,Object> result=new LinkedHashMap<>();
        result.put("events",new ArrayList<>(matches.subList(0,end)));
        result.put("nextCursor",end<matches.size()?matches.get(end-1).get("id"):null);
        result.put("observedAt",Instant.now().toString());
        if(subscription!=null)result.put("subscriptionId",subscription);
        return result;
    }

    private static Path segment(Path log,boolean target,boolean previous){
        return log.resolveSibling(log.getFileName()+(target?".target-events":".events")+(previous?".1":""));
    }

    private static void read(Path path,String subscription,List<Map<String,String>> events)throws IOException{
        try(InputStream input=Files.newInputStream(path,LinkOption.NOFOLLOW_LINKS);
            ByteArrayOutputStream buffer=new ByteArrayOutputStream()){
            byte[] bytes=new byte[4096];
            for(int n;(n=input.read(bytes))!=-1;){
                if(buffer.size()+n>SEGMENT_BYTES)throw new IOException("DIAGNOSTICS_SEGMENT_LIMIT");
                buffer.write(bytes,0,n);
            }
            String text=new String(buffer.toByteArray(),StandardCharsets.US_ASCII);
            for(String line:text.split("\n")){
                if(line.length()>224)continue;
                String[] fields=line.split(" ",-1);
                if((fields.length!=4&&fields.length!=5)||!fields[0].matches(EVENT_ID))continue;
                try{
                    Map<String,String> item=new LinkedHashMap<>();
                    item.put("id",fields[0]);
                    item.put("at",Instant.parse(fields[1]).toString());
                    Event event=Event.valueOf(fields[2]);
                    if(event.target()!=(subscription!=null)||fields.length==5&&event!=Event.CAPTURE_FAILURE)continue;
                    item.put("event",event.name());
                    if(event.target()){
                        if(!subscription.equals(fields[3]))continue;
                    } else if (event == Event.CAPTURE_FAILURE) {
                        item.put("phase", Phase.valueOf(fields[3]).name());
                        if (fields.length == 5 && captureCode(fields[4])) item.put("code", fields[4]);
                    } else if (event == Event.WORKER_EXITED) {
                        item.put("exitCode", Integer.toString(Integer.parseInt(fields[3])));
                    } else if (!"-".equals(fields[3])) continue;
                    events.add(item);
                }catch(IllegalArgumentException|java.time.format.DateTimeParseException rejected){
                    // Return only records that match the structured diagnostic format.
                }
            }
        }catch(NoSuchFileException ignored){
            // A worker has not emitted an event for this segment yet.
        }
    }
}
