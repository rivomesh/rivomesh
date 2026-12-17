package io.github.rivomesh.platform;

import io.github.rivomesh.LegacyJdbcOperations;


import static io.github.rivomesh.api.WorkerDiagnosticProvider.copyText;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.FailureDiagnostics;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.LocalJournalCheckpointRecovery;
import io.github.rivomesh.cdc.PipelineFailure.Phase;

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
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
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
        BACKPRESSURE, BACKPRESSURE_CLEARED, JOURNAL_CHECKPOINT_RECOVERED,
        SNAPSHOT_STARTED, SNAPSHOT_COMPLETE, CAPTURE_RECOVERED,
        TARGET_PAUSED, TARGET_RETRYING, TARGET_RETRY_CLEARED, TARGET_SNAPSHOT_DELIVERED;

        boolean target(){return this==TARGET_PAUSED||this==TARGET_RETRYING||this==TARGET_RETRY_CLEARED||this==TARGET_SNAPSHOT_DELIVERED;}
    }

    private static final int SEGMENT_BYTES=64*1024;
    private static final int ROTATED_SEGMENTS=7;
    private static final Duration RETENTION=Duration.ofDays(14);
    private static final int LEGACY_LOG_BYTES=512*1024;
    private static final String EVENT_ID="[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}";
    private static final String SUBSCRIPTION_ID="[A-Za-z0-9][A-Za-z0-9._-]{0,127}";
    private static final Pattern TARGET_FAILURE=Pattern.compile(
            "(TARGET_PAUSED|TARGET_RETRYING) ("+SUBSCRIPTION_ID+") ([A-Z][A-Z0-9_]{0,127})");
    private static final Pattern TARGET_RECOVERY=Pattern.compile("(TARGET_RETRY_CLEARED|TARGET_SNAPSHOT_DELIVERED) ("+SUBSCRIPTION_ID+")");
    private static final String TABLE_REFERENCE = "[0-9a-f]{64}";
    private static final Pattern SNAPSHOT_STAGE = Pattern.compile(
            "PIPELINE_STAGE (SNAPSHOT_STARTED|SNAPSHOT_COMPLETE)(?: (" + TABLE_REFERENCE + ")(?: ([0-9]{1,19}))?)?");

    private static final Pattern RAW_RETRY = Pattern.compile(
            "PIPELINE_RETRY ([A-Za-z0-9_]*)(?: ([A-Z_]+) ([A-Z][A-Z0-9_]{1,127}) ([0-9]{1,19}))?");
    private static final Pattern RAW_FAILURE = Pattern.compile(
            "PIPELINE_DIAGNOSTIC ([A-Z_]+) ([A-Z][A-Z0-9_]{1,127})");

    // Some pipeline codes originate from exception messages. Expose only codes with a known public meaning.
    private static final Set<String> PUBLIC_CAPTURE_CODES = Set.of(
            LocalJournalCheckpointRecovery.DAMAGED, LocalJournalCheckpointRecovery.UNVERIFIED,
            "SOURCE_AUTHENTICATION_FAILED", "SOURCE_CONNECTION_UNAVAILABLE", "SOURCE_CONNECTION_TIMEOUT",
            "SOURCE_QUERY_INTERRUPTED", "SOURCE_CONNECTION_PERMISSION_DENIED",
            "SOURCE_SCHEMA_CHANGED_REQUIRES_PLAN", "BEFORE_IMAGE_OCCURRENCE_MISSING",
            "TRANSACTION_EXCEEDS_JOURNAL_QUOTA", "JOURNAL_WORKSPACE_REQUIRES_QUOTA_PLAN");
    private static final Set<String> PUBLIC_RETRY_CODES = Set.of("JOURNAL_BUSY", "JOURNAL_LEASE_LOST", "PIPELINE_PAUSED");
    private static final Set<String> PUBLIC_TARGET_CODES = Set.of(
            "TARGET_CONNECTION_RETRY", "TARGET_PREPARE_ERROR", "TARGET_WRITE_FAILED");

    private record TextEvidence(String key, Map<String, String> fields, Set<String> optional) {
        TextEvidence {
            optional = optional == null ? Set.of() : Set.copyOf(optional);
        }
        void validate() {
            if (key == null || !key.matches("[a-z][A-Za-z0-9]{0,63}") || fields == null
                    || fields.isEmpty() || fields.size() > 16 || !fields.keySet().containsAll(optional)
                    || optional.size() == fields.size())
                throw new IllegalStateException("WORKER_DIAGNOSTICS_V1_CATALOG_INVALID");
            fields.forEach((name, pattern) -> {
                if (!name.matches("[a-z][A-Za-z0-9]{0,63}") || pattern == null || pattern.length() > 256)
                    throw new IllegalStateException("WORKER_DIAGNOSTICS_V1_CATALOG_INVALID");
                Pattern.compile(pattern);
            });
        }

        void copy(JsonNode input, com.fasterxml.jackson.databind.node.ObjectNode context) {
            var source = input.path(key);
            if (!source.isObject()) return;
            var evidence = Codec.JSON.createObjectNode();
            fields.forEach((name, pattern) -> copyText(source, evidence, name, pattern));
            if (fields.keySet().stream().allMatch(name -> optional.contains(name) || evidence.has(name)))
                context.set(key, evidence);
        }
    }

    private record RetainedCodes(Set<String> capture, Set<String> target, Set<String> control,
                                 Map<String, TextEvidence> evidence) {}

    private static final RetainedCodes RETAINED_CODES = loadRetainedCodes();

    private WorkerDiagnostics(){}

    private static RetainedCodes loadRetainedCodes() {
        try (var input = WorkerDiagnostics.class.getResourceAsStream("/META-INF/rivomesh/worker-diagnostics-v1.json")) {
            if (input == null) throw new IllegalStateException("WORKER_DIAGNOSTICS_V1_CATALOG_MISSING");
            var codes = Codec.JSON.readValue(input, RetainedCodes.class);
            var control = codes.control() == null ? Set.<String>of() : Set.copyOf(codes.control());
            if (codes.capture() == null || codes.target() == null
                    || java.util.stream.Stream.of(codes.capture(), codes.target(), control).flatMap(Set::stream)
                            .anyMatch(code -> code == null || !code.matches("[A-Z][A-Z0-9_]{1,127}")))
                throw new IllegalStateException("WORKER_DIAGNOSTICS_V1_CATALOG_INVALID");
            var evidence = codes.evidence() == null ? Map.<String, TextEvidence>of() : Map.copyOf(codes.evidence());
            evidence.forEach((code, profile) -> {
                if (!codes.capture().contains(code) && !codes.target().contains(code))
                    throw new IllegalStateException("WORKER_DIAGNOSTICS_V1_CATALOG_INVALID");
                profile.validate();
            });
            return new RetainedCodes(Set.copyOf(codes.capture()), Set.copyOf(codes.target()), control, evidence);
        } catch (IOException invalid) {
            throw new IllegalStateException("WORKER_DIAGNOSTICS_V1_CATALOG_INVALID", invalid);
        }
    }

    private static boolean publicCaptureCode(String code) {
        return code != null && (PUBLIC_CAPTURE_CODES.contains(code) || RETAINED_CODES.capture().contains(code));
    }

    private static boolean publicTargetCode(String code) {
        return code != null && (PUBLIC_TARGET_CODES.contains(code) || RETAINED_CODES.target().contains(code));
    }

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
        if (publicCaptureCode(code)) detail += " " + code;
        append(rawLog, Event.CAPTURE_FAILURE, detail);
    }

    static synchronized void observeSnapshot(Path rawLog, String message) throws IOException {
        var fields = SNAPSHOT_STAGE.matcher(message);
        if (!fields.matches()) return;
        Event event = Event.valueOf(fields.group(1));
        String table = fields.group(2);
        String rows = fields.group(3);
        if (table == null) append(rawLog, event, "-");
        else if (event == Event.SNAPSHOT_STARTED && rows == null) append(rawLog, event, table);
        else if (event == Event.SNAPSHOT_COMPLETE && rows != null) {
            try { append(rawLog, event, table + " " + Long.parseLong(rows)); }
            catch (NumberFormatException invalid) { /* Invalid progress report. */ }
        }
    }

    static synchronized boolean observeRetry(Path rawLog, String message) throws IOException {
        var fields = RAW_RETRY.matcher(message);
        if (!fields.matches()) return false;
        if (fields.group(2) == null) {
            String code = legacyRetryCode(fields.group(1));
            append(rawLog, Event.RETRY, code == null ? "-" : Phase.JOURNAL_STORAGE.name() + " " + code);
            return !"PIPELINE_PAUSED".equals(code);
        }
        try {
            var phase = Phase.valueOf(fields.group(2));
            var code = fields.group(3);
            long delay = Long.parseLong(fields.group(4));
            append(rawLog, Event.RETRY, phase.name() + " "
                    + (publicRetryCode(code) ? code : "-") + " " + delay);
            return !"PIPELINE_PAUSED".equals(code);
        } catch (IllegalArgumentException rejected) {
            // Return only structured, recognized retry data.
            return false;
        }
    }

    private static boolean publicRetryCode(String code) {
        return PUBLIC_RETRY_CODES.contains(code) || publicCaptureCode(code);
    }

    private static String legacyRetryCode(String exceptionName) {
        return switch (exceptionName) {
            case "Busy" -> "JOURNAL_BUSY";
            case "Fenced" -> "JOURNAL_LEASE_LOST";
            case "PipelinePaused" -> "PIPELINE_PAUSED";
            default -> null;
        };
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

    static synchronized void productEvent(Path rawLog, String event, String code) {
        var kind = LegacyJdbcOperations.diagnosticEvent(event);
        if (kind == null || !event.matches("[A-Z][A-Z0-9_]{0,127}")) return;
        String safe = publicCode(code);
        String detail = switch (kind) {
            case NONE -> "-";
            case SCHEMA_FAILURE -> safe == null ? "DDL" : "DDL " + safe;
        };
        try { append(rawLog, event, false, detail); }
        catch (IOException ignored) { /* Best effort. */ }
    }

    static synchronized void observeTarget(Path rawLog,String message)throws IOException{
        Matcher fields=TARGET_RECOVERY.matcher(message);
        boolean success=fields.matches();
        if (!success) {
            fields=TARGET_FAILURE.matcher(message);
            if (!fields.matches()) return;
        }
        Event event = Event.valueOf(fields.group(1));
        String detail = fields.group(2);
        if (!success && publicTargetCode(fields.group(3)))
            detail += " " + fields.group(3);
        append(rawLog,event,detail);
    }

    private static void append(Path rawLog,Event event,String detail)throws IOException{
        append(rawLog, event.name(), event.target(), detail);
    }

    private static void append(Path rawLog, String event, boolean target, String detail) throws IOException {
        byte[] line=(UUID.randomUUID()+" "+Instant.now()+" "+event+" "+detail+"\n")
                .getBytes(StandardCharsets.US_ASCII);
        appendLine(segment(rawLog,target),line);
        String filename=rawLog.getFileName().toString();
        if (filename.endsWith(".log") && rawLog.getParent()!=null) {
            String taskId=filename.substring(0,filename.length()-4);
            if (taskId.matches(SUBSCRIPTION_ID)) {
                var fields=new ArrayList<Map<String,String>>(1);
                Set<String> subscriptions=target ? Set.of(detail.split(" ", 2)[0]) : null;
                readLine(new String(line,StandardCharsets.US_ASCII).stripTrailing(),subscriptions,fields);
                if (!fields.isEmpty()) {
                    var nodeEvent=fields.getFirst();
                    nodeEvent.put("taskId",taskId);
                    appendLine(nodeTimeline(rawLog.getParent()),
                            (Codec.encode(nodeEvent)+"\n").getBytes(StandardCharsets.UTF_8));
                }
            }
        }
    }

    private static void appendLine(Path current, byte[] line) throws IOException {
        if (line.length > SEGMENT_BYTES) throw new IOException("DIAGNOSTICS_SEGMENT_LIMIT");
        if (Files.isRegularFile(current, LinkOption.NOFOLLOW_LINKS) && Files.size(current)+line.length>SEGMENT_BYTES) {
            prune(current, Instant.now().minus(RETENTION));
            for (int index=ROTATED_SEGMENTS; index>0; index--) {
                Path from = index == 1 ? current : rotated(current, index-1);
                if (Files.isRegularFile(from, LinkOption.NOFOLLOW_LINKS))
                    Files.move(from, rotated(current,index), StandardCopyOption.REPLACE_EXISTING);
            }
        }
        try (OutputStream out=Files.newOutputStream(current, StandardOpenOption.CREATE, StandardOpenOption.APPEND,
                LinkOption.NOFOLLOW_LINKS)) {
            PrivateFiles.ownerOnly(current);
            out.write(line);
        }
    }

    static Instant cleanupCutoff(String raw) {
        try {
            Instant cutoff=Instant.parse(raw);
            if (cutoff.isAfter(Instant.now().minus(Duration.ofDays(1))))
                throw new IllegalArgumentException("DIAGNOSTICS_PAGE_INVALID");
            return cutoff;
        } catch (NullPointerException | DateTimeParseException invalid) {
            throw new IllegalArgumentException("DIAGNOSTICS_PAGE_INVALID");
        }
    }

    static synchronized int pruneTask(Path log, Instant cutoff) throws IOException {
        return prune(segment(log,false),cutoff) + prune(segment(log,true),cutoff) + prune(failureSegment(log),cutoff);
    }

    private static int prune(Path current, Instant cutoff) throws IOException {
        int removed = 0;
        for (int index=1; index<=ROTATED_SEGMENTS; index++) {
            Path path=rotated(current,index);
            if (Files.isRegularFile(path,LinkOption.NOFOLLOW_LINKS)
                    && Files.getLastModifiedTime(path,LinkOption.NOFOLLOW_LINKS).toInstant().isBefore(cutoff)
                    && Files.deleteIfExists(path)) removed++;
        }
        return removed;
    }

    private static Path rotated(Path current, int index) {
        return current.resolveSibling(current.getFileName()+"."+index);
    }

    private static List<Path> retained(Path current) {
        List<Path> paths=new ArrayList<>();
        Instant cutoff=Instant.now().minus(RETENTION);
        for (int index=ROTATED_SEGMENTS; index>0; index--) {
            Path path=rotated(current,index);
            try {
                if (Files.isRegularFile(path,LinkOption.NOFOLLOW_LINKS)
                        && !Files.getLastModifiedTime(path,LinkOption.NOFOLLOW_LINKS).toInstant().isBefore(cutoff))
                    paths.add(path);
            } catch (NoSuchFileException ignored) { /* Rotated segment already absent. */ }
            catch (IOException unavailable) { /* Other segments may still be readable. */ }
        }
        paths.add(current);
        return paths;
    }


    static void recordFailure(Path rawLog, String phase, String code, String subscription, Throwable failure) {
        try { observeFailure(rawLog,Codec.encode(FailureDiagnostics.context(phase,code,subscription,failure))); }
        catch (RuntimeException ignored) { /* Best effort for controller errors. */ }
    }

    static synchronized void observeFailure(Path rawLog, String json) {
        try {
            var context = publicFailure(json);
            if (context != null) appendLine(failureSegment(rawLog),
                    (context+"\n").getBytes(StandardCharsets.UTF_8));
        } catch (IOException | RuntimeException ignored) { /* A missing context must not stop diagnostics. */ }
    }

    private static Path failureSegment(Path log) {
        return log.resolveSibling(log.getFileName()+".failures");
    }

    static String publicCode(String code) {
        if (code == null) return null;
        return publicRetryCode(code) || publicTargetCode(code) || RETAINED_CODES.control().contains(code) || MountedFileWorkspace.errorCode(code) || NativeSnapshotWorkspace.publicCode(code)
                || code.matches("SQL_(?:[A-Z0-9]{5}|UNKNOWN)_-?[0-9]{1,10}|WORKER_EXIT_-?[0-9]{1,10}")
                || Set.of("SOURCE_FAILED","JOURNAL_FAILED","CONTROL_FAILED","STORAGE_ERROR","CONFIG_INVALID").contains(code) ? code : null;
    }

    private static JsonNode publicFailure(String json) throws IOException {
        if (json.length() > 8192) return null;
        var input = Codec.JSON.readTree(json);
        if (input == null || !input.isObject()) return null;
        String phase = input.path("phase").asText();
        if (!Set.of("STATUS_READ","WORKER_START","CONTROL_ACTION","TARGET_PAUSED","TARGET_RETRYING").contains(phase)) {
            try { Phase.valueOf(phase); }
            catch (IllegalArgumentException invalid) { return null; }
        }
        var context = Codec.JSON.createObjectNode().put("at",Instant.parse(input.path("at").asText()).toString()).put("phase",phase);
        String code = publicCode(input.path("code").textValue());
        if (code != null) context.put("code",code);
        copyText(input,context,"subscriptionId",SUBSCRIPTION_ID);
        copyText(input,context,"sourceTable","[^\\p{Cntrl}]{1,256}");
        var sourceColumn = input.path("sourceColumn");
        if (sourceColumn.isObject()) {
            var evidence = Codec.JSON.createObjectNode();
            for (String key : List.of("schema","table","column","type","decodedType"))
                copyText(sourceColumn,evidence,key,"[^\\p{Cntrl}]{1,128}");
            copyText(sourceColumn,evidence,"oid","[0-9]{1,10}");
            if (sourceColumn.path("typeModifier").isInt()) evidence.put("typeModifier",sourceColumn.get("typeModifier").intValue());
            if (evidence.has("table") && evidence.has("column")) context.set("sourceColumn",evidence);
        }
        WorkerProductDiagnostics.copyEvidence(code, input, context);
        var productEvidence = code == null ? null : RETAINED_CODES.evidence().get(code);
        if (productEvidence != null) productEvidence.copy(input, context);
        var causes = context.putArray("causes");
        for (var source : input.path("causes")) {
            if (causes.size() >= 6) break;
            var cause = causes.addObject();
            int parent = source.path("parent").asInt(-1);
            if (parent >= 0 && parent < causes.size()-1) {
                copyText(source,cause,"relation","CAUSE|JDBC_NEXT|SUPPRESSED");
                if (cause.has("relation")) cause.put("parent",parent);
            }
            copyText(source,cause,"type","[A-Za-z0-9_.$]{1,160}");
            String category = source.path("category").asText();
            for (var value : FailureDiagnostics.Category.values())
                if (value.name().equals(category)) cause.put("category",category);
            copyText(source,cause,"sqlState","[A-Z0-9]{5}");
            if (source.path("vendorCode").isInt()) cause.put("vendorCode",source.get("vendorCode").intValue());
            var frames = cause.putArray("frames");
            for (var stack : source.path("frames")) {
                if (frames.size() >= 4) break;
                var frame = frames.addObject();
                copyText(stack,frame,"type","[A-Za-z0-9_.$]{1,160}");
                copyText(stack,frame,"method","[A-Za-z0-9_.$<>]{1,160}");
                if (stack.path("line").isInt()) frame.put("line",stack.get("line").intValue());
            }
        }
        return context;
    }

    static synchronized List<JsonNode> failureContexts(Path rawLog, Set<String> subscriptions) throws IOException {
        List<JsonNode> failures = new ArrayList<>();
        for (Path path : retained(failureSegment(rawLog))) {
            try {
                if (Files.size(path) > SEGMENT_BYTES) throw new IOException("DIAGNOSTICS_SEGMENT_LIMIT");
                try (var reader = new java.io.BufferedReader(new java.io.InputStreamReader(
                        Files.newInputStream(path,LinkOption.NOFOLLOW_LINKS),StandardCharsets.UTF_8))) {
                    for (String line; (line=reader.readLine()) != null;) {
                        try {
                            var failure = publicFailure(line);
                            if (failure != null && (!failure.has("subscriptionId")
                                    || subscriptions.contains(failure.get("subscriptionId").textValue()))) failures.add(failure);
                        } catch (IOException | RuntimeException invalid) { /* A partial record is unusable. */ }
                    }
                }
            } catch (NoSuchFileException ignored) { /* No failures recorded in this segment. */ }
        }
        Collections.reverse(failures);
        return failures;
    }

    static synchronized Map<String,Object> bundleEvents(Path rawLog, Set<String> subscriptions) throws IOException {
        var failures = failureContexts(rawLog,subscriptions);
        var targetEvents = new ArrayList<Map<String,String>>();
        for (Path path : retained(segment(rawLog,true))) read(path,subscriptions,targetEvents);
        Collections.reverse(targetEvents);
        return Map.of("failureContexts",failures.stream().limit(16).toList(),
                "failureContextsTruncated",failures.size()>16,"capture",page(rawLog,"",25,null),
                "targetEvents",targetEvents.stream().limit(25).toList(),"targetEventsTruncated",targetEvents.size()>25);
    }

    static synchronized Map<String,Object> page(Path rawLog,String cursor,int limit,String subscription)throws IOException{
        return page(rawLog,cursor,limit,subscription,null,null);
    }

    static synchronized Map<String,Object> page(Path rawLog,String cursor,int limit,String subscription,
                                               String category,String since)throws IOException{
        return page(rawLog,cursor,limit,subscription,category,since,true);
    }

    static synchronized Map<String,Object> page(Path rawLog,String cursor,int limit,String subscription,
                                               String category,String since,boolean includeTechnicalDetails)throws IOException{
        Instant earliest=validatePage(cursor,limit,subscription,category,since);
        List<Map<String,String>> events=new ArrayList<>();
        Set<String> targets = subscription == null ? null : Set.of(subscription);
        for (Path path : retained(segment(rawLog,subscription!=null))) read(path,targets,events);
        Collections.reverse(events);
        if (subscription == null && events.stream().anyMatch(event ->
                "RETRY".equals(event.get("event")) && !event.containsKey("phase")
                || "CAPTURE_FAILURE".equals(event.get("event")) && !event.containsKey("code"))) {
            enrichLegacyEvents(rawLog, events);
        }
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
        else if (includeTechnicalDetails) {
            var details = sourceConnectionFailures(rawLog, events, matches.subList(0, end));
            if (!details.isEmpty()) result.put("sourceConnectionFailures", details);
        }
        return result;
    }

    private static Map<String, JsonNode> sourceConnectionFailures(Path log, List<Map<String,String>> history,
                                                                   List<Map<String,String>> page) throws IOException {
        var selected = page.stream().filter(event -> "CAPTURE_FAILURE".equals(event.get("event"))
                && "SOURCE_CONNECT".equals(event.get("phase")) && event.containsKey("code")).toList();
        if (selected.isEmpty()) return Map.of();
        var contexts = failureContexts(log, Set.of());
        var result = new LinkedHashMap<String,JsonNode>();
        for (var event : selected) {
            Instant time = Instant.parse(event.get("at"));
            String code = event.get("code");
            var related = contexts.stream().filter(item -> "SOURCE_CONNECT".equals(item.path("phase").asText())
                    && code.equals(item.path("code").asText()))
                    .filter(item -> {
                        var delay = Duration.between(Instant.parse(item.path("at").asText()), time);
                        return !delay.isNegative() && delay.compareTo(Duration.ofSeconds(2)) < 0;
                    }).limit(2).toList();
            if (related.size() == 1) result.put(event.get("id"), related.getFirst());
            else if (related.isEmpty() && "SOURCE_CONNECTION_TIMEOUT".equals(code)
                    && history.stream().filter(item -> code.equals(item.get("code"))).count() == 1) {
                var legacy = terminalConnectionTimeout(log, time);
                if (legacy != null) result.put(event.get("id"), legacy);
            }
        }
        return result;
    }

    private static final Pattern LEGACY_CAUSE = Pattern.compile("^Caused by: ([A-Za-z0-9_.$]{1,160})(?::.*)?$");
    private static final Pattern LEGACY_FRAME = Pattern.compile("^\\s+at ([A-Za-z0-9_.$]{1,160})\\.([A-Za-z0-9_$<>]{1,160})\\([^)]*\\)$");

    private static JsonNode terminalConnectionTimeout(Path log, Instant time) {
        // Recover a terminal stack only for a unique matching marker in an intact raw log.
        if (Files.exists(log.resolveSibling(log.getFileName()+".1"), LinkOption.NOFOLLOW_LINKS)) return null;
        String content;
        try (var input = Files.newInputStream(log, LinkOption.NOFOLLOW_LINKS)) {
            byte[] bytes = input.readNBytes(LEGACY_LOG_BYTES+1);
            if (bytes.length == 0 || bytes.length > LEGACY_LOG_BYTES || bytes[bytes.length-1]!='\n') return null;
            content = new String(bytes, StandardCharsets.ISO_8859_1);
        } catch (IOException unavailable) { return null; }
        String marker = "\nPIPELINE_DIAGNOSTIC SOURCE_CONNECT SOURCE_CONNECTION_TIMEOUT\n";
        int start = content.indexOf(marker);
        if (start < 0 || start != content.lastIndexOf(marker)) return null;
        String stack = content.substring(start+marker.length());
        if (!stack.startsWith("Exception in thread \"main\" io.github.rivomesh.cdc.PipelineFailure: SOURCE_CONNECT\n")
                || stack.contains("\nPIPELINE_DIAGNOSTIC ") || stack.contains("\nPIPELINE_RETRY ")) return null;
        var result = Codec.JSON.createObjectNode().put("at",time.toString()).put("phase","SOURCE_CONNECT")
                .put("code","SOURCE_CONNECTION_TIMEOUT").put("origin","LEGACY_TERMINAL_STACK");
        var causes = result.putArray("causes");
        com.fasterxml.jackson.databind.node.ArrayNode frames = null;
        for (String line : stack.split("\n")) {
            var cause = LEGACY_CAUSE.matcher(line);
            if (cause.matches() && causes.size() < 4) {
                frames = causes.addObject().put("type",cause.group(1)).putArray("frames");
                continue;
            }
            var frame = LEGACY_FRAME.matcher(line);
            if (frames != null && frames.size() < 8 && frame.matches())
                frames.addObject().put("type",frame.group(1)).put("method",frame.group(2));
        }
        return causes.isEmpty() ? null : result;
    }

    private record LegacyMarker(Event event, String phase, String code) {}

    private static void enrichLegacyEvents(Path log, List<Map<String,String>> newestFirst) {
        // Old structured records omitted diagnostic codes. Use raw markers only when both complete
        // streams still line up, so a missing, rotated or delayed log cannot assign the wrong cause.
        if (Files.exists(log.resolveSibling(log.getFileName() + ".1"), LinkOption.NOFOLLOW_LINKS)
                || Files.exists(rotated(segment(log,false),1), LinkOption.NOFOLLOW_LINKS)
                || !Files.isRegularFile(log, LinkOption.NOFOLLOW_LINKS)) return;
        var structured = newestFirst.reversed().stream()
                .filter(item -> !item.get("event").startsWith("WORKER_") && !item.get("event").startsWith("SNAPSHOT_")).toList();
        var markers = new ArrayList<LegacyMarker>();
        try (var input = Files.newInputStream(log,LinkOption.NOFOLLOW_LINKS)) {
            var bytes = input.readNBytes(LEGACY_LOG_BYTES + 1);
            if (bytes.length > LEGACY_LOG_BYTES || bytes.length == 0 || bytes[bytes.length - 1] != '\n') return;
            for (String raw : new String(bytes, StandardCharsets.ISO_8859_1).split("\n")) {
                var marker = legacyMarker(raw.trim());
                if (marker != null) markers.add(marker);
            }
        } catch (IOException unavailable) {
            return;
        }
        if (markers.size() != structured.size()) return;
        for (int index = 0; index < markers.size(); index++) {
            var marker = markers.get(index);
            var event = structured.get(index);
            boolean sameEvent = marker.event().name().equals(event.get("event"))
                    || marker.event() == Event.CAPTURE_READY && Event.CAPTURE_RECOVERED.name().equals(event.get("event"));
            if (!sameEvent
                    || marker.event() == Event.CAPTURE_FAILURE
                    && (!marker.phase().equals(event.get("phase"))
                    || event.containsKey("code") && !event.get("code").equals(marker.code()))) return;
        }
        for (int index = 0; index < markers.size(); index++) {
            var marker = markers.get(index);
            var event = structured.get(index);
            if (marker.event() == Event.CAPTURE_FAILURE && publicCaptureCode(marker.code())) {
                event.putIfAbsent("code", marker.code());
            }
            if (marker.event() != Event.RETRY || event.containsKey("phase")) continue;
            if (marker.code() != null) {
                event.put("phase", Phase.JOURNAL_STORAGE.name());
                event.put("code", marker.code());
            } else if (index > 0) {
                var prior = structured.get(index - 1);
                if ("CAPTURE_FAILURE".equals(prior.get("event"))
                        && Duration.between(Instant.parse(prior.get("at")), Instant.parse(event.get("at")))
                        .abs().compareTo(Duration.ofSeconds(1)) < 0) {
                    event.put("phase", prior.get("phase"));
                    if (prior.containsKey("code")) event.put("code", prior.get("code"));
                }
            }
        }
    }

    private static LegacyMarker legacyMarker(String line) {
        return switch (line) {
            case "PIPELINE_DIAGNOSTIC CLEAR" -> new LegacyMarker(Event.CAPTURE_READY, null, null);
            case LocalJournalCheckpointRecovery.RECOVERED ->
                    new LegacyMarker(Event.JOURNAL_CHECKPOINT_RECOVERED, null, null);
            case "JOURNAL_BACKPRESSURE" -> new LegacyMarker(Event.BACKPRESSURE, null, null);
            case "JOURNAL_BACKPRESSURE_CLEARED" -> new LegacyMarker(Event.BACKPRESSURE_CLEARED, null, null);
            default -> {
                var retry = RAW_RETRY.matcher(line);
                if (retry.matches()) yield new LegacyMarker(Event.RETRY, null, legacyRetryCode(retry.group(1)));
                var failure = RAW_FAILURE.matcher(line);
                yield failure.matches() ? new LegacyMarker(Event.CAPTURE_FAILURE, failure.group(1), failure.group(2)) : null;
            }
        };
    }

    private static Path segment(Path log,boolean target){
        return log.resolveSibling(log.getFileName()+(target?".target-events":".events"));
    }

    private static Path nodeTimeline(Path directory) {
        return directory.resolve("node-diagnostics.jsonl");
    }

    static final class ControlEvents {
        private final java.util.ArrayDeque<Map<String,String>> events = new java.util.ArrayDeque<>();

        synchronized void record(String phase,String problem,Long epoch) {
            String code = problem==null ? "OK" : switch (problem) {
                case "NODE_REGISTRATION_FENCED","NODE_ID_IN_USE","CONTROL_VOTER_NOT_ADMITTED",
                     "CONTROL_STORE_UNAVAILABLE","CONTROL_VOTER_CHANGE_PENDING",
                     "CONTROL_VOTER_RECONCILIATION_FAILED" -> problem;
                default -> "CONTROL_CONFLICT";
            };
            var event = Map.of("phase",phase,"code",code,"epoch",java.util.Objects.toString(epoch,""));
            if (!events.isEmpty() && events.getFirst().entrySet().containsAll(event.entrySet())) return;
            var row = new java.util.HashMap<>(event);
            row.put("at",Instant.now().toString());
            events.addFirst(Map.copyOf(row));
            if (events.size()>25) events.removeLast();
        }

        synchronized List<Map<String,String>> snapshot() { return List.copyOf(events); }
    }

    static JsonNode platformPage(Object page) {
        com.fasterxml.jackson.databind.node.ObjectNode result = Codec.JSON.valueToTree(page);
        result.retain("nodeId","coverage","observedAt","events","nextCursor");
        for (var event : result.required("events")) {
            var row = (com.fasterxml.jackson.databind.node.ObjectNode) event;
            row.retain("id","at","event","code");
            if (publicCode(row.path("code").textValue()) == null) row.remove("code");
        }
        return result;
    }

    static synchronized Map<String,Object> nodePage(Path directory, String cursor, int limit, String taskId,
                                                     String since, java.util.function.Predicate<String> allowed)
            throws IOException {
        Instant earliest=validatePage(cursor,limit,taskId,null,since);
        var rows=new ArrayList<JsonNode>();
        for (Path path : retained(nodeTimeline(directory))) {
            for (String line : readText(path, StandardCharsets.UTF_8).split("\n")) {
                if (line.isEmpty()) continue;
                try {
                    JsonNode row=Codec.JSON.readTree(line);
                    String subject=row.path("taskId").asText();
                    if (subject.matches(SUBSCRIPTION_ID) && allowed.test(subject)
                            && (taskId==null || taskId.equals(subject))
                            && row.path("id").asText().matches(EVENT_ID)
                            && (earliest==null || !Instant.parse(row.path("at").asText()).isBefore(earliest)))
                        rows.add(row);
                } catch (IOException | IllegalArgumentException | DateTimeParseException invalid) {
                    // A partial write cannot supply an event.
                }
            }
        }
        Collections.reverse(rows);
        int start=0;
        if (!cursor.isEmpty()) {
            while (start<rows.size() && !rows.get(start).path("id").asText().equals(cursor)) start++;
            if (start==rows.size()) throw new TaskService.Conflict("DIAGNOSTICS_CURSOR_EXPIRED");
            start++;
        }
        int end=Math.min(start+limit,rows.size());
        var result=new LinkedHashMap<String,Object>();
        result.put("events",rows.subList(start,end));
        result.put("nextCursor",end<rows.size()?rows.get(end-1).path("id").asText():null);
        result.put("observedAt",Instant.now().toString());
        return result;
    }

    static synchronized int pruneNode(Path directory, Instant cutoff) throws IOException {
        return prune(nodeTimeline(directory),cutoff);
    }

    private static String readText(Path path, java.nio.charset.Charset charset) throws IOException {
        try (InputStream input=Files.newInputStream(path,LinkOption.NOFOLLOW_LINKS)) {
            byte[] bytes=input.readNBytes(SEGMENT_BYTES+1);
            if (bytes.length>SEGMENT_BYTES) throw new IOException("DIAGNOSTICS_SEGMENT_LIMIT");
            return new String(bytes,charset);
        } catch (NoSuchFileException ignored) {
            return "";
        }
    }

    private static void read(Path path,Set<String> subscriptions,List<Map<String,String>> events)throws IOException{
        for (String line : readText(path,StandardCharsets.US_ASCII).split("\n"))
            readLine(line,subscriptions,events);
    }

    private static void readLine(String line,Set<String> subscriptions,List<Map<String,String>> events) {
        if(line.length()>272)return;
        String[] fields=line.split(" ",-1);
        if(fields.length<4||fields.length>6||!fields[0].matches(EVENT_ID))return;
        try{
            Map<String,String> item=new LinkedHashMap<>();
            item.put("id",fields[0]);
            item.put("at",Instant.parse(fields[1]).toString());
            var productEvent = subscriptions == null ? LegacyJdbcOperations.diagnosticEvent(fields[2]) : null;
            if (productEvent != null) {
                switch (productEvent) {
                    case NONE -> {
                        if (fields.length != 4 || !"-".equals(fields[3])) return;
                    }
                    case SCHEMA_FAILURE -> {
                        if (fields.length > 5 || !"DDL".equals(fields[3])) return;
                        item.put("phase","DDL");
                        if (fields.length == 5 && publicCode(fields[4]) != null) item.put("code",fields[4]);
                    }
                }
                item.put("event", fields[2]);
                events.add(item);
                return;
            }
            Event event=Event.valueOf(fields[2]);
            if(event.target()!=(subscriptions!=null))return;
            if(fields.length==6 && event!=Event.RETRY)return;
            if(fields.length==5 && event!=Event.RETRY && event!=Event.CAPTURE_FAILURE
                    && event!=Event.TARGET_PAUSED && event!=Event.TARGET_RETRYING && event!=Event.SNAPSHOT_COMPLETE)return;
            item.put("event",event.name());
            if(event.target()){
                if(!subscriptions.contains(fields[3]))return;
                item.put("subscriptionId",fields[3]);
                if(fields.length==5 && publicTargetCode(fields[4]))item.put("code",fields[4]);
            } else if (event == Event.SNAPSHOT_STARTED || event == Event.SNAPSHOT_COMPLETE) {
                if (!"-".equals(fields[3])) {
                    if (!fields[3].matches(TABLE_REFERENCE) || (fields.length == 5) != (event == Event.SNAPSHOT_COMPLETE)) return;
                    item.put("tableReference", fields[3]);
                    if (fields.length == 5) {
                        if (!fields[4].matches("[0-9]{1,19}")) return;
                        item.put("snapshotRows", Long.toString(Long.parseLong(fields[4])));
                    }
                } else if (fields.length != 4) return;
            } else if (event == Event.CAPTURE_FAILURE) {
                item.put("phase", Phase.valueOf(fields[3]).name());
                if (fields.length == 5 && publicCaptureCode(fields[4])) item.put("code", fields[4]);
            } else if (event == Event.RETRY && !"-".equals(fields[3])) {
                item.put("phase", Phase.valueOf(fields[3]).name());
                if (fields.length >= 5 && publicRetryCode(fields[4])) item.put("code", fields[4]);
                if (fields.length == 6 && fields[5].matches("[0-9]{1,19}"))
                    item.put("retryDelayMillis", Long.toString(Long.parseLong(fields[5])));
            } else if (event == Event.WORKER_EXITED) {
                item.put("exitCode", Integer.toString(Integer.parseInt(fields[3])));
            } else if (!"-".equals(fields[3])) return;
            events.add(item);
        }catch(IllegalArgumentException|java.time.format.DateTimeParseException rejected){
            // Return only records that match the structured diagnostic format.
        }
    }
}
