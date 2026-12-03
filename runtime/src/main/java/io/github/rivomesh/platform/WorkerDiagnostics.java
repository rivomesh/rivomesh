package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.FailureDiagnostics;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.LocalJournalCheckpointRecovery;
import io.github.rivomesh.cdc.GaussTargetProfile;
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
        GAUSS_DDL_OUTSIDE_SCOPE, GAUSS_DDL_REPLAYED, GAUSS_DDL_AUTO_BLOCKED,
        GAUSS_CN_DN_CHECK_SKIPPED,
        TARGET_PAUSED, TARGET_RETRYING, TARGET_RETRY_CLEARED;

        boolean target(){return this==TARGET_PAUSED||this==TARGET_RETRYING||this==TARGET_RETRY_CLEARED;}
    }

    private static final int SEGMENT_BYTES=64*1024;
    private static final int LEGACY_LOG_BYTES=512*1024;
    private static final String EVENT_ID="[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}";
    private static final String SUBSCRIPTION_ID="[A-Za-z0-9][A-Za-z0-9._-]{0,127}";
    private static final Pattern TARGET_FAILURE=Pattern.compile(
            "(TARGET_PAUSED|TARGET_RETRYING) ("+SUBSCRIPTION_ID+") ([A-Z][A-Z0-9_]{0,127})");
    private static final Pattern TARGET_RECOVERY=Pattern.compile("(TARGET_RETRY_CLEARED) ("+SUBSCRIPTION_ID+")");

    private static final Pattern RAW_RETRY = Pattern.compile(
            "PIPELINE_RETRY ([A-Za-z0-9_]*)(?: ([A-Z_]+) ([A-Z][A-Z0-9_]{1,127}) ([0-9]{1,19}))?");
    private static final Pattern RAW_FAILURE = Pattern.compile(
            "PIPELINE_DIAGNOSTIC ([A-Z_]+) ([A-Z][A-Z0-9_]{1,127})");

    // Some pipeline codes originate from exception messages. Expose only codes with a known public meaning.
    private static final Set<String> PUBLIC_CAPTURE_CODES = Set.of(
            LocalJournalCheckpointRecovery.DAMAGED, LocalJournalCheckpointRecovery.UNVERIFIED,
            "SOURCE_AUTHENTICATION_FAILED", "SOURCE_CONNECTION_UNAVAILABLE", "SOURCE_CONNECTION_TIMEOUT",
            "SQLSERVER_CDC_RETENTION_GAP",
            "SOURCE_QUERY_INTERRUPTED", "SOURCE_CONNECTION_PERMISSION_DENIED",
            "SOURCE_SCHEMA_CHANGED_REQUIRES_PLAN", "GAUSSDB_DDL_REQUIRES_PLAN", "BEFORE_IMAGE_OCCURRENCE_MISSING",
            "GAUSSDB_DDL_FRAME_INVALID", "GAUSSDB_DDL_STREAM_PROFILE_UNSUPPORTED",
            "TRANSACTION_EXCEEDS_JOURNAL_QUOTA", "JOURNAL_WORKSPACE_REQUIRES_QUOTA_PLAN",
            GaussTargetProfile.DISTRIBUTED_SOURCE_UNQUALIFIED, "GAUSSDB_DISTRIBUTED_COORDINATOR_REQUIRED",
            "GAUSSDB_CENTRALIZED_SNAPSHOT_PROFILE_UNSUPPORTED", "GAUSSDB_CDC_BASELINE_SLOT_HAS_CHANGES",
            "GAUSSDB_CDC_BASELINE_WAL_NOT_FLUSHED", "GAUSSDB_CDC_BASELINE_WAL_UNAVAILABLE",
            "GAUSSDB_CDC_BASELINE_SNAPSHOT_MISSING", "GAUSSDB_CDC_CN_DN_CHECK_DENIED",
            "GAUSSDB_CDC_CN_DN_CHECK_UNSUPPORTED",
            "GAUSSDB_CDC_CN_REPLICATION_CONNECTION_UNAVAILABLE",
            "GAUSSDB_CDC_CN_DN_SLOTS_UNVERIFIED", "GAUSSDB_CDC_CN_SLOT_INVALID",
            "GAUSSDB_CDC_CN_SLOT_MISSING", "GAUSSDB_CDC_CN_DISCONNECTED",
            "GAUSSDB_CDC_COLUMN_TYPE_UNSUPPORTED", "GAUSSDB_CDC_DEVELOPER_UNAVAILABLE",
            "POSTGRESQL_TYPE_UNSUPPORTED", "POSTGRESQL_NUMERIC_PRECISION_REQUIRED", "GAUSSDB_CHARACTER_LENGTH_UNSUPPORTED",
            "POSTGRESQL_GENERATED_COLUMN_REQUIRES_PLAN",
            "GAUSSDB_SOURCE_GENERATED_COLUMN_REQUIRES_PLAN", "GAUSSDB_CDC_VALUE_INVALID",
            "GAUSSDB_CDC_CN_TEXT_FORMAT_UNSUPPORTED",
            "GAUSSDB_CDC_EMPTY_SOURCE_BASELINE_REQUIRED", "GAUSSDB_CDC_FULL_ROW_IMAGE_REQUIRED",
            "GAUSSDB_CDC_FULL_ROW_TABLE_REQUIRED", "GAUSSDB_CDC_KEYLESS_BASELINE_REQUIRED",
            "GAUSSDB_CDC_KEYLESS_FULL_IDENTITY_REQUIRED", "GAUSSDB_CDC_OLD_PRIMARY_KEY_MISSING",
            "GAUSSDB_CDC_PRIMARY_KEY_REQUIRED", "GAUSSDB_CDC_REGULAR_ROW_TABLE_REQUIRED",
            "GAUSSDB_CDC_REPLICA_IDENTITY_UNSUPPORTED", "GAUSSDB_CDC_ROW_SECURITY_UNSUPPORTED",
            "GAUSSDB_CDC_SLOT_AHEAD_OF_JOURNAL", "GAUSSDB_CDC_SLOT_IN_USE", "GAUSSDB_CDC_SLOT_MISSING",
            "GAUSSDB_CDC_SLOT_PROFILE_MISMATCH", "GAUSSDB_CDC_SLOT_REQUIRES_LSN",
            "GAUSSDB_CDC_START_SLOT_MISMATCH", "GAUSSDB_CDC_TEXT_TUPLE_INVALID",
            "GAUSSDB_SQL_DECODING", "GAUSSDB_CDC_DURABLE_BOUNDARY_MISSING", "GAUSSDB_CDC_TRANSACTION_INVALID",
            "GAUSSDB_CDC_CLIENT_UTF8_REQUIRED", "GAUSSDB_CDC_SOURCE_TEXT_NOT_UTF8");
    private static final Set<String> PUBLIC_RETRY_CODES = Set.of("JOURNAL_BUSY", "JOURNAL_LEASE_LOST", "PIPELINE_PAUSED");
    private static final Set<String> PUBLIC_TARGET_CODES = Set.of(
            "TARGET_CONNECTION_RETRY", "TARGET_PREPARE_ERROR", "TARGET_WRITE_FAILED",
            "CLICKHOUSE_CONNECTION_RETRY", "DORIS_CONNECTION_RETRY", "DORIS_SQL_CONNECTION_RETRY",
            "HIVE_CONNECTION_RETRY");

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
        if (code != null && PUBLIC_CAPTURE_CODES.contains(code)) detail += " " + code;
        append(rawLog, Event.CAPTURE_FAILURE, detail);
    }

    static synchronized void observeRetry(Path rawLog, String message) throws IOException {
        var fields = RAW_RETRY.matcher(message);
        if (!fields.matches()) return;
        if (fields.group(2) == null) {
            String code = legacyRetryCode(fields.group(1));
            append(rawLog, Event.RETRY, code == null ? "-" : Phase.JOURNAL_STORAGE.name() + " " + code);
            return;
        }
        try {
            var phase = Phase.valueOf(fields.group(2));
            var code = fields.group(3);
            long delay = Long.parseLong(fields.group(4));
            append(rawLog, Event.RETRY, phase.name() + " "
                    + (publicRetryCode(code) ? code : "-") + " " + delay);
        } catch (IllegalArgumentException rejected) {
            // Return only structured, recognized retry data.
        }
    }

    private static boolean publicRetryCode(String code) {
        return PUBLIC_RETRY_CODES.contains(code) || PUBLIC_CAPTURE_CODES.contains(code);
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

    static synchronized void gaussReplayBlocked(Path rawLog, String code) {
        String safe = publicCode(code);
        try { append(rawLog,Event.GAUSS_DDL_AUTO_BLOCKED,safe == null ? "DDL" : "DDL "+safe); }
        catch (IOException ignored) { /* Best effort. */ }
    }

    static synchronized void observeTarget(Path rawLog,String message)throws IOException{
        Matcher fields=message.startsWith("TARGET_RETRY_CLEARED ")
                ?TARGET_RECOVERY.matcher(message):TARGET_FAILURE.matcher(message);
        if (!fields.matches()) return;
        Event event = Event.valueOf(fields.group(1));
        String detail = fields.group(2);
        if (event != Event.TARGET_RETRY_CLEARED && PUBLIC_TARGET_CODES.contains(fields.group(3)))
            detail += " " + fields.group(3);
        append(rawLog,event,detail);
    }

    private static void append(Path rawLog,Event event,String detail)throws IOException{
        byte[] line=(UUID.randomUUID()+" "+Instant.now()+" "+event.name()+" "+detail+"\n")
                .getBytes(StandardCharsets.US_ASCII);
        appendLine(segment(rawLog,event.target(),false),segment(rawLog,event.target(),true),line);
    }

    private static void appendLine(Path current, Path previous, byte[] line) throws IOException {
        if(Files.isRegularFile(current,LinkOption.NOFOLLOW_LINKS)&&Files.size(current)+line.length>SEGMENT_BYTES)
            Files.move(current,previous,StandardCopyOption.REPLACE_EXISTING);
        try(OutputStream out=Files.newOutputStream(current,StandardOpenOption.CREATE,StandardOpenOption.APPEND,
                LinkOption.NOFOLLOW_LINKS)){
            PrivateFiles.ownerOnly(current);
            out.write(line);
        }
    }

    static void recordFailure(Path rawLog, String phase, String code, String subscription, Throwable failure) {
        try { observeFailure(rawLog,Codec.encode(FailureDiagnostics.context(phase,code,subscription,failure))); }
        catch (RuntimeException ignored) { /* Best effort for controller errors. */ }
    }

    static synchronized void observeFailure(Path rawLog, String json) {
        try {
            var context = publicFailure(json);
            if (context != null) appendLine(failureSegment(rawLog,false),failureSegment(rawLog,true),
                    (context+"\n").getBytes(StandardCharsets.UTF_8));
        } catch (IOException | RuntimeException ignored) { /* A missing context must not stop diagnostics. */ }
    }

    private static Path failureSegment(Path log, boolean previous) {
        return log.resolveSibling(log.getFileName()+".failures"+(previous?".1":""));
    }

    static String publicCode(String code) {
        if (code == null) return null;
        return publicRetryCode(code) || PUBLIC_TARGET_CODES.contains(code) || MountedFileWorkspace.errorCode(code) || NativeSnapshotWorkspace.publicCode(code)
                || code.matches("SQL_(?:[A-Z0-9]{5}|UNKNOWN)_-?[0-9]{1,10}|WORKER_EXIT_-?[0-9]{1,10}")
                || Set.of("SOURCE_FAILED","JOURNAL_FAILED","CONTROL_FAILED","STORAGE_ERROR","CONFIG_INVALID",
                "GAUSSDB_DDL_PROFILE_UNSUPPORTED","GAUSSDB_DDL_CAPTURE_CUT_CHANGED","GAUSSDB_DDL_SOURCE_CUT_CHANGED",
                "GAUSSDB_DDL_SOURCE_DDL_UNAVAILABLE","GAUSSDB_DDL_BATCH_UNSUPPORTED","GAUSSDB_DDL_CATALOG_CHANGED",
                "GAUSSDB_DDL_DROP_COLUMN_DEPENDENCY_UNSUPPORTED",
                "GAUSSDB_DDL_TABLE_NOT_CAPTURED","GAUSSDB_DDL_TARGET_CUT_CHANGED","GAUSSDB_DDL_APPROVAL_REQUIRED",
                "GAUSSDB_DDL_INTENT_CHANGED","GAUSSDB_DDL_APPROVED_PLAN_CHANGED","GAUSSDB_DDL_MIGRATION_PENDING",
                "GAUSSDB_DDL_DELIVERY_NOT_DRAINED","GAUSSDB_DDL_BACKFILL_UNVERIFIED","GAUSSDB_DDL_SNAPSHOT_INCOMPLETE",
                "GAUSSDB_DDL_TARGET_SCOPE_INVALID","GAUSSDB_DDL_TARGET_CONSTRAINT_REVIEW_REQUIRED",
                "GAUSSDB_DDL_ROW_STREAM_UNVERIFIED","GAUSSDB_CDC_CN_DN_RISK_ACCEPTED",
                "GAUSSDB_CDC_CN_DN_RISK_SCOPE_CHANGED").contains(code) ? code : null;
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
        var slotPosition = input.path("gaussSlotPosition");
        if ("GAUSSDB_CDC_SLOT_AHEAD_OF_JOURNAL".equals(code) && slotPosition.path("configuredStart").isBoolean()) {
            var evidence = Codec.JSON.createObjectNode().put("configuredStart",slotPosition.get("configuredStart").booleanValue());
            copyText(slotPosition,evidence,"slot","[a-z_][a-z0-9_]{0,62}");
            copyText(slotPosition,evidence,"node","[^\\p{Cntrl}]{1,128}");
            for (String key : List.of("requiredCsn","confirmedCsn")) copyText(slotPosition,evidence,key,"[0-9]{1,20}");
            if (evidence.size() == 5) context.set("gaussSlotPosition",evidence);
        }
        var retention = input.path("sqlServerRetention");
        if ("SQLSERVER_CDC_RETENTION_GAP".equals(code) && retention.isObject()) {
            var evidence = Codec.JSON.createObjectNode();
            copyText(retention,evidence,"table","[A-Za-z_][A-Za-z0-9_]{0,127}\\.[A-Za-z_][A-Za-z0-9_]{0,127}");
            copyText(retention,evidence,"captureInstance","[A-Za-z_][A-Za-z0-9_]{0,99}");
            for (String key : List.of("checkpointLsn","nextLsn","minimumLsn"))
                copyText(retention,evidence,key,"[0-9a-f]{20}");
            if (evidence.size()==5) context.set("sqlServerRetention",evidence);
        }
        var causes = context.putArray("causes");
        for (var source : input.path("causes")) {
            if (causes.size() >= 4) break;
            var cause = causes.addObject();
            copyText(source,cause,"type","[A-Za-z0-9_.$]{1,160}");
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
        var ddl = input.path("gaussDdl");
        if (ddl.isObject() && ddl.path("statements").isInt() && ddl.path("mixed").isBoolean()) {
            var evidence = context.putObject("gaussDdl").put("statements",ddl.get("statements").intValue())
                    .put("mixed",ddl.get("mixed").booleanValue());
            copyText(ddl,evidence,"commitLsn","[0-9A-Fa-f]{1,8}/[0-9A-Fa-f]{1,8}");
            copyText(ddl,evidence,"transactionDigest","[a-f0-9]{64}");
            var examples = evidence.putArray("examples");
            for (var example : ddl.path("examples")) {
                if (examples.size() >= 8) break;
                var item = examples.addObject();
                copyText(example,item,"format","TDDL|JDDL");
                copyText(example,item,"operation","[A-Z_]{1,16}");
                copyText(example,item,"kind","[A-Z_]{1,20}");
            }
        }
        return context;
    }

    private static void copyText(JsonNode input, com.fasterxml.jackson.databind.node.ObjectNode output, String field, String pattern) {
        String value = input.path(field).textValue();
        if (value != null && value.matches(pattern)) output.put(field,value);
    }

    static synchronized List<JsonNode> failureContexts(Path rawLog, Set<String> subscriptions) throws IOException {
        List<JsonNode> failures = new ArrayList<>();
        for (boolean previous : new boolean[]{true,false}) {
            Path path = failureSegment(rawLog,previous);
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
        read(segment(rawLog,true,true),subscriptions,targetEvents);
        read(segment(rawLog,true,false),subscriptions,targetEvents);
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
        Instant earliest=validatePage(cursor,limit,subscription,category,since);
        List<Map<String,String>> events=new ArrayList<>();
        Set<String> targets = subscription == null ? null : Set.of(subscription);
        read(segment(rawLog,subscription!=null,true),targets,events);
        read(segment(rawLog,subscription!=null,false),targets,events);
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
        else {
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
                || Files.exists(segment(log,false,true), LinkOption.NOFOLLOW_LINKS)
                || !Files.isRegularFile(log, LinkOption.NOFOLLOW_LINKS)) return;
        var structured = newestFirst.reversed().stream()
                .filter(item -> !item.get("event").startsWith("WORKER_")).toList();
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
            if (!marker.event().name().equals(event.get("event"))
                    || marker.event() == Event.CAPTURE_FAILURE
                    && (!marker.phase().equals(event.get("phase"))
                    || event.containsKey("code") && !event.get("code").equals(marker.code()))) return;
        }
        for (int index = 0; index < markers.size(); index++) {
            var marker = markers.get(index);
            var event = structured.get(index);
            if (marker.event() == Event.CAPTURE_FAILURE && PUBLIC_CAPTURE_CODES.contains(marker.code())) {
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

    private static Path segment(Path log,boolean target,boolean previous){
        return log.resolveSibling(log.getFileName()+(target?".target-events":".events")+(previous?".1":""));
    }

    private static void read(Path path,Set<String> subscriptions,List<Map<String,String>> events)throws IOException{
        try(InputStream input=Files.newInputStream(path,LinkOption.NOFOLLOW_LINKS);
            ByteArrayOutputStream buffer=new ByteArrayOutputStream()){
            byte[] bytes=new byte[4096];
            for(int n;(n=input.read(bytes))!=-1;){
                if(buffer.size()+n>SEGMENT_BYTES)throw new IOException("DIAGNOSTICS_SEGMENT_LIMIT");
                buffer.write(bytes,0,n);
            }
            String text=new String(buffer.toByteArray(),StandardCharsets.US_ASCII);
            for(String line:text.split("\n")){
                if(line.length()>272)continue;
                String[] fields=line.split(" ",-1);
                if(fields.length<4||fields.length>6||!fields[0].matches(EVENT_ID))continue;
                try{
                    Map<String,String> item=new LinkedHashMap<>();
                    item.put("id",fields[0]);
                    item.put("at",Instant.parse(fields[1]).toString());
                    Event event=Event.valueOf(fields[2]);
                    if(event.target()!=(subscriptions!=null))continue;
                    if(fields.length==6 && event!=Event.RETRY)continue;
                    if(fields.length==5 && event!=Event.RETRY && event!=Event.CAPTURE_FAILURE && event!=Event.GAUSS_DDL_AUTO_BLOCKED
                            && event!=Event.TARGET_PAUSED && event!=Event.TARGET_RETRYING)continue;
                    item.put("event",event.name());
                    if(event.target()){
                        if(!subscriptions.contains(fields[3]))continue;
                        item.put("subscriptionId",fields[3]);
                        if(fields.length==5 && PUBLIC_TARGET_CODES.contains(fields[4]))item.put("code",fields[4]);
                    } else if (event == Event.GAUSS_DDL_AUTO_BLOCKED) {
                        if (!"DDL".equals(fields[3])) continue;
                        item.put("phase","DDL");
                        if (fields.length == 5 && publicCode(fields[4]) != null) item.put("code",fields[4]);
                    } else if (event == Event.CAPTURE_FAILURE) {
                        item.put("phase", Phase.valueOf(fields[3]).name());
                        if (fields.length == 5 && PUBLIC_CAPTURE_CODES.contains(fields[4])) item.put("code", fields[4]);
                    } else if (event == Event.RETRY && !"-".equals(fields[3])) {
                        item.put("phase", Phase.valueOf(fields[3]).name());
                        if (fields.length >= 5 && publicRetryCode(fields[4])) item.put("code", fields[4]);
                        if (fields.length == 6 && fields[5].matches("[0-9]{1,19}"))
                            item.put("retryDelayMillis", Long.toString(Long.parseLong(fields[5])));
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
