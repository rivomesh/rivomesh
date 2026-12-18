package io.github.rivomesh.platform;

import io.github.rivomesh.api.EmbeddedStorage;
import io.github.rivomesh.api.EmbeddedStorage.FileMode;
import io.github.rivomesh.api.EmbeddedStorage.FileKind;

import io.github.rivomesh.Model;
import io.github.rivomesh.cdc.Codec;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.SecureRandom;
import java.sql.*;
import java.time.Instant;
import java.util.*;
import java.util.function.Predicate;

/** Local durable security events. Retained rows form a verified chain rooted in an explicit retention anchor. */
final class AuditStore implements AutoCloseable {
    static final String ZERO=String.join("",Collections.nCopies(64,"0"));
    private static final int VERIFY_PAGE_SIZE = 256;
    private static final System.Logger LOG = System.getLogger(AuditStore.class.getName());
    static final class Unavailable extends IOException {Unavailable(Throwable cause){super("AUDIT_UNAVAILABLE",cause);}}
    static final String EVENT_CONTEXT = "eventContext";
    static final String ACTOR_NAME = "actorNameAtEvent";
    static final String AUTHORIZATION_CHANGE = "authorizationChange";

    public static final class Event {
        public int version=1;
        public long sequence;
        public String id=UUID.randomUUID().toString(),at=Instant.now().toString(),kind,correlation,clientRequestHash;
        public String actorId,actorRole,action,taskId,operationHash,peer,status,code;
        public Integer httpStatus;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public WorkspaceSqlAudit sql;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String subjectId,accessIdentity,accessRevision;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String workspaceTable;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public Integer workspacePlannedRows;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public Map<String,Object> migrationAnchor;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
        public long accessVersion;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
        public String originNodeId, originStoreId, originHash, nodeId;
        @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
        public long originSequence;

        void actor(AccessControl.Principal principal) {
            if (principal == null) return;
            actorId = principal.id;
            actorRole = principal.role.name();
            rememberActorName(principal.auditDisplayName == null ? principal.id : principal.auditDisplayName);
        }

        void rememberActorName(String name) {
            if (name != null && AccountGrants.validName(name)) putContext(ACTOR_NAME, name);
        }

        void authorizationChange(Map<String,Object> change) {
            if (!change.isEmpty()) putContext(AUTHORIZATION_CHANGE, change);
        }

        void copyActor(Event from) {
            actorId = from.actorId;
            actorRole = from.actorRole;
            if (from.migrationAnchor != null && from.migrationAnchor.get(EVENT_CONTEXT) instanceof Map<?,?> context
                    && context.get(ACTOR_NAME) instanceof String name) rememberActorName(name);
        }

        private void putContext(String key, Object value) {
            // The v1 envelope's optional map is already accepted by installed audit readers.
            var envelope = new java.util.LinkedHashMap<String,Object>();
            var context = new java.util.LinkedHashMap<String,Object>();
            if (migrationAnchor != null) {
                envelope.putAll(migrationAnchor);
                if (migrationAnchor.get(EVENT_CONTEXT) instanceof Map<?,?> existing)
                    existing.forEach((field, data) -> context.put((String) field, data));
            }
            context.put(key, value);
            envelope.put(EVENT_CONTEXT, context);
            migrationAnchor = envelope;
        }
    }
    record WorkspaceEntry(String at, String statement, String outcome, Long elapsedMillis, Long returnedRows,
                          Long affectedRows, Boolean truncated, String code, String sqlState) {}
    private final Connection connection;
    private final Path detailKey;
    private ControlCipher detailCipher;
    private final JdbcAuditTimeline timeline = new JdbcAuditTimeline("rm_audit_event", "rm_audit_time", null);
    private final int retention;
    // Connection-local candidates only. Rebuild from verified rows and recheck authorization on every read.
    private record Candidates(String table, Predicate<Event> includes, JdbcAuditTimeline timeline) {
        Candidates(String table, Predicate<Event> includes) {
            this(table, includes, new JdbcAuditTimeline("rm_audit_event", table, null));
        }
    }
    private static final Candidates PLATFORM = new Candidates("rm_platform_time",
            e -> AuditProjection.platformCandidate(e.kind, e.action));
    private static final Candidates SQL = new Candidates("rm_sql_time",
            e -> e.sql != null && AuditSearch.sqlExecution(e.sql.statement(), e.sql.elapsedMillis()));
    private static final Candidates CHANGES = new Candidates("rm_change_time",
            e -> AuditSearch.workspaceChange(e.kind, e.action, e.httpStatus));
    private static final List<Candidates> CANDIDATES = List.of(PLATFORM, SQL, CHANGES);

    private void indexCandidates(List<Event> events) throws SQLException {
        for (var index : CANDIDATES)
            index.timeline.add(connection, events.stream().filter(index.includes).toList());
    }

    private String identity;
    String identity(){return identity;}
    private boolean closed;
    AuditStore(Path data,int retention)throws IOException{
        this.retention=retention;Connection opened=null;
        detailKey = data.resolve("audit").resolve("workspace-sql.key");
        try{
            Path directory=data.resolve("audit");PrivateFiles.directory(directory);
            try{Files.setPosixFilePermissions(directory,PosixFilePermissions.fromString("rwx------"));}catch(UnsupportedOperationException ignored){}
            Path file=directory.resolve("events").toAbsolutePath().normalize();
            var storage = EmbeddedStorage.require();
            String databaseFile = storage.fileName("events", FileKind.DATA);
            if(file.toString().contains(";")||Files.isSymbolicLink(directory.resolve(databaseFile)))throw new IOException("AUDIT_PATH_INVALID");
            opened=DriverManager.getConnection(storage.url(file, FileMode.AUDIT),"sa","");
            connection=opened;PrivateFiles.ownerOnly(directory.resolve(databaseFile));
            try(Statement sql=connection.createStatement()){
                sql.execute("CREATE TABLE IF NOT EXISTS rm_audit_state (id INT PRIMARY KEY, anchor_seq BIGINT NOT NULL, anchor_hash VARCHAR(64) NOT NULL, last_seq BIGINT NOT NULL, last_hash VARCHAR(64) NOT NULL, store_id VARCHAR(36) NOT NULL)");
                sql.execute("CREATE TABLE IF NOT EXISTS rm_audit_event (event_seq BIGINT PRIMARY KEY, event_key VARCHAR(64) NOT NULL UNIQUE, payload VARCHAR(8192) NOT NULL, previous_hash VARCHAR(64) NOT NULL, event_hash VARCHAR(64) NOT NULL)");
                sql.execute(timeline.schema());
                for (var index : CANDIDATES) {
                    sql.execute("CREATE LOCAL TEMPORARY TABLE " + index.table
                            + " (event_seq BIGINT PRIMARY KEY, at_second BIGINT NOT NULL, at_nano INT NOT NULL)");
                    sql.execute("CREATE INDEX " + index.table + "_order ON " + index.table
                            + " (at_second DESC,at_nano DESC,event_seq DESC)");
                }
                sql.execute("CREATE INDEX IF NOT EXISTS rm_audit_time_order ON rm_audit_time (at_second DESC,at_nano DESC,event_seq DESC)");
                sql.execute("""
                        CREATE TABLE IF NOT EXISTS rm_workspace_history (
                            scope_hash VARCHAR(64) NOT NULL,
                            event_seq BIGINT NOT NULL REFERENCES rm_audit_event(event_seq) ON DELETE CASCADE,
                            PRIMARY KEY (scope_hash, event_seq))
                        """);
                sql.execute("""
                        CREATE TABLE IF NOT EXISTS rm_workspace_sql_detail (
                            event_seq BIGINT PRIMARY KEY REFERENCES rm_audit_event(event_seq) ON DELETE CASCADE,
                            envelope CLOB NOT NULL)
                        """);
                sql.execute("CREATE TABLE IF NOT EXISTS rm_access_anchor (id INT PRIMARY KEY,directory_id VARCHAR(36),directory_version BIGINT NOT NULL,directory_revision VARCHAR(36))");
                sql.execute("INSERT INTO rm_access_anchor SELECT 1,NULL,0,NULL WHERE NOT EXISTS (SELECT 1 FROM rm_access_anchor)");
                sql.execute("INSERT INTO rm_audit_state SELECT 1,0,'"+ZERO+"',0,'"+ZERO+"','"+UUID.randomUUID().toString()+"' WHERE NOT EXISTS (SELECT 1 FROM rm_audit_state)");
            }
            verify();
        }catch(Exception failure){if(opened!=null)try{opened.close();}catch(SQLException ignored){}throw new Unavailable(failure);}
    }
    static String hash(String value) { return Codec.sha256(value); }
    private long anchor,last;private String anchorHash,lastHash;
    private void head()throws SQLException,IOException{
        try(Statement sql=connection.createStatement();ResultSet row=sql.executeQuery("SELECT anchor_seq,anchor_hash,last_seq,last_hash,store_id FROM rm_audit_state WHERE id=1")){
            if(!row.next())throw new IOException("AUDIT_CHAIN_INVALID");anchor=row.getLong(1);anchorHash=row.getString(2);last=row.getLong(3);lastHash=row.getString(4);identity=row.getString(5);
            if(identity==null||!identity.matches("[a-f0-9-]{36}")||anchor<0||last<anchor||!anchorHash.matches("[a-f0-9]{64}")||!lastHash.matches("[a-f0-9]{64}"))throw new IOException("AUDIT_CHAIN_INVALID");
        }
    }
    static String chain(long sequence,String previous,String payload){return hash(sequence+"\n"+previous+"\n"+payload);}
    private Event event(ResultSet row,long expected,String previous)throws Exception{
        long sequence=row.getLong("event_seq");String payload=row.getString("payload"),rowHash=row.getString("event_hash");
        if(sequence!=expected||!previous.equals(row.getString("previous_hash"))||!chain(sequence,previous,payload).equals(rowHash))throw new IOException("AUDIT_CHAIN_INVALID");
        Event value=Model.JSON.readValue(payload,Event.class);if(value.version!=1||value.sequence!=sequence||!value.id.equals(row.getString("event_key")))throw new IOException("AUDIT_CHAIN_INVALID");return value;
    }
    private void verify() throws Exception {
        int isolation = connection.getTransactionIsolation();
        connection.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
        connection.setAutoCommit(false);
        try {
            head();
            long retained = last - anchor;
            long started = System.nanoTime();
            if (retained >= VERIFY_PAGE_SIZE)
                LOG.log(System.Logger.Level.INFO, "AUDIT_VERIFY_STARTED retainedEvents={0}", retained);

            long covered = timeline.coveredThrough(connection, anchor);
            long checked = anchor;
            long lowerBound = Long.MIN_VALUE;
            String previous = anchorHash;
            // The embedded store may materialize an unbounded ordered result in a temporary store.
            try (PreparedStatement query = connection.prepareStatement("""
                    SELECT event_seq, event_key, payload, previous_hash, event_hash
                    FROM rm_audit_event WHERE event_seq >= ? ORDER BY event_seq LIMIT ?
                    """)) {
                query.setInt(2, VERIFY_PAGE_SIZE);
                do {
                    int count = 0;
                    var missing = new ArrayList<Event>();
                    var page = new ArrayList<Event>();
                    query.setLong(1, lowerBound);
                    try (ResultSet rows = query.executeQuery()) {
                        while (rows.next()) {
                            if (checked == last) throw new IOException("AUDIT_CHAIN_INVALID");
                            Event verified = event(rows, ++checked, previous);
                            page.add(verified);
                            if (checked > covered) missing.add(verified);
                            previous = rows.getString("event_hash");
                            count++;
                        }
                    }
                    timeline.add(connection, missing);
                    indexCandidates(page);
                    if (count < VERIFY_PAGE_SIZE || checked == Long.MAX_VALUE) break;
                    lowerBound = checked + 1;
                } while (true);
            }
            if (checked != last || !previous.equals(lastHash)) throw new IOException("AUDIT_CHAIN_INVALID");
            connection.commit();
            if (retained >= VERIFY_PAGE_SIZE)
                LOG.log(System.Logger.Level.INFO, "AUDIT_VERIFY_COMPLETE retainedEvents={0} elapsedMs={1}",
                        retained, (System.nanoTime() - started) / 1_000_000);
        } finally {
            connection.rollback();
            connection.setAutoCommit(true);
            connection.setTransactionIsolation(isolation);
        }
    }
    void append(Event input) throws Unavailable {
        append(input, null);
    }

    synchronized void append(Event input, WorkspaceSqlDetail detail) throws Unavailable {
        try{
            if(closed)throw new IOException("AUDIT_CLOSED");
            if(input==null||input.id==null||!input.id.matches("[a-f0-9-]{36}")||input.sequence!=0)throw new IOException("AUDIT_EVENT_INVALID");
            connection.setAutoCommit(false);head();
            try (var find = connection.prepareStatement("SELECT payload FROM rm_audit_event WHERE event_key=?")) {
                find.setString(1, input.id);
                try (var row = find.executeQuery()) {
                    if (row.next()) {
                        var saved = Model.JSON.readValue(row.getString(1), Event.class);
                        var requested = Model.JSON.readValue(Model.JSON.writeValueAsBytes(input), Event.class);
                        requested.sequence = saved.sequence;
                        if (!Model.JSON.valueToTree(saved).equals(Model.JSON.valueToTree(requested))
                                || detail != null && workspaceSqlDetail(input.id).filter(detail::equals).isEmpty())
                            throw new IOException("AUDIT_EVENT_COLLISION");
                        connection.commit();
                        return;
                    }
                }
            }
            Event value=Model.JSON.readValue(Model.JSON.writeValueAsBytes(input),Event.class);value.sequence=last+1;
            String payload=Model.JSON.writeValueAsString(value);if(payload.length()>8192)throw new IOException("AUDIT_EVENT_TOO_LARGE");String next=chain(value.sequence,lastHash,payload);
            try(PreparedStatement insert=connection.prepareStatement("INSERT INTO rm_audit_event VALUES(?,?,?,?,?)")){
                insert.setLong(1,value.sequence);insert.setString(2,value.id);insert.setString(3,payload);insert.setString(4,lastHash);insert.setString(5,next);insert.executeUpdate();
            }
            if (detail != null) {
                if (!workspaceDetailEvent(value)) throw new IOException("AUDIT_SQL_DETAIL_INVALID");
                String envelope = detailCipher().seal(value.id + "\n" + next, Model.JSON.writeValueAsString(detail));
                try (PreparedStatement insert = connection.prepareStatement("INSERT INTO rm_workspace_sql_detail VALUES (?,?)")) {
                    insert.setLong(1, value.sequence);
                    insert.setString(2, envelope);
                    insert.executeUpdate();
                }
            }
            timeline.add(connection, List.of(value));
            indexCandidates(List.of(value));
            if (workspaceExecution(value)) {
                try (PreparedStatement index=connection.prepareStatement("INSERT INTO rm_workspace_history VALUES (?,?)")) {
                    index.setString(1,value.operationHash);
                    index.setLong(2,value.sequence);
                    index.executeUpdate();
                }
            }
            if(value.accessVersion>0){
                Map<String,Object> anchor=accessAnchor();long version=((Number)anchor.get("version")).longValue();
                if (TenantMigration.ACTION.equals(value.action)
                        && !hash(String.valueOf(anchor.get("revision"))).equals(value.operationHash))
                    throw new IOException("ACCOUNT_AUDIT_ANCHOR_MISMATCH");
                if(value.accessVersion!=version+1||version>0&&!Objects.equals(value.accessIdentity,anchor.get("identity"))||value.accessIdentity==null||!value.accessIdentity.matches("[a-f0-9-]{36}")||value.accessRevision==null||!value.accessRevision.matches("[a-f0-9-]{36}"))throw new IOException("ACCOUNT_AUDIT_ANCHOR_MISMATCH");
                try(PreparedStatement update=connection.prepareStatement("UPDATE rm_access_anchor SET directory_id=?,directory_version=?,directory_revision=? WHERE id=1")){update.setString(1,value.accessIdentity);update.setLong(2,value.accessVersion);update.setString(3,value.accessRevision);if(update.executeUpdate()!=1)throw new IOException("ACCOUNT_AUDIT_ANCHOR_MISMATCH");}
            }
            long cut=value.sequence-retention;
            if(cut>anchor){
                try(PreparedStatement find=connection.prepareStatement("SELECT event_hash FROM rm_audit_event WHERE event_seq=?")){find.setLong(1,cut);try(ResultSet row=find.executeQuery()){if(!row.next())throw new IOException("AUDIT_CHAIN_INVALID");anchorHash=row.getString(1);anchor=cut;}}
                for (var index : CANDIDATES) {
                    try (var prune = connection.prepareStatement("DELETE FROM " + index.table + " WHERE event_seq<=?")) {
                        prune.setLong(1, cut);
                        prune.executeUpdate();
                    }
                }
                try(PreparedStatement delete=connection.prepareStatement("DELETE FROM rm_audit_event WHERE event_seq<=?")){delete.setLong(1,cut);delete.executeUpdate();}
            }
            try(PreparedStatement update=connection.prepareStatement("UPDATE rm_audit_state SET anchor_seq=?,anchor_hash=?,last_seq=?,last_hash=? WHERE id=1")){
                update.setLong(1,anchor);update.setString(2,anchorHash);update.setLong(3,value.sequence);update.setString(4,next);if(update.executeUpdate()!=1)throw new IOException("AUDIT_CHAIN_INVALID");
            }
            connection.commit();
        }catch(Exception failure){try{connection.rollback();}catch(SQLException ignored){}throw new Unavailable(failure);}
        finally{try{connection.setAutoCommit(true);}catch(SQLException ignored){}}
    }
    synchronized void prepareWorkspaceSqlDetail() throws Unavailable {
        try {
            if (closed) throw new IOException("AUDIT_CLOSED");
            detailCipher();
        } catch (Exception failure) {
            throw new Unavailable(failure);
        }
    }

    private ControlCipher detailCipher() throws IOException, SQLException {
        if (detailCipher != null) return detailCipher;
        if (Files.isSymbolicLink(detailKey)) throw new IOException("AUDIT_SQL_KEY_INVALID");
        if (!Files.exists(detailKey, LinkOption.NOFOLLOW_LINKS)) {
            try (var query = connection.createStatement();
                 var rows = query.executeQuery("SELECT 1 FROM rm_workspace_sql_detail LIMIT 1")) {
                if (rows.next()) throw new IOException("AUDIT_SQL_KEY_MISSING");
            }
            byte[] key = new byte[32];
            new SecureRandom().nextBytes(key);
            try {
                PrivateFiles.write(detailKey, Base64.getEncoder().encode(key));
            } finally {
                Arrays.fill(key, (byte) 0);
            }
        }
        String key = new String(PrivateFiles.read(detailKey, 128), StandardCharsets.US_ASCII);
        detailCipher = new ControlCipher(key, "workspace-sql", identity);
        return detailCipher;
    }

    Optional<WorkspaceSqlDetail> workspaceSqlDetail(String id) throws Unavailable {
        return workspaceSqlDetail(id, null);
    }

    Optional<WorkspaceSqlDetail> workspaceSqlDetail(String id, WorkspaceSqlDetail.Origin origin) throws Unavailable {
        return workspaceSqlDetail(id,origin,null);
    }

    synchronized Optional<WorkspaceSqlDetail> workspaceSqlDetail(String id, WorkspaceSqlDetail.Origin origin,
                                                                 AuditProjection scope) throws Unavailable {
        try {
            if (closed) throw new IOException("AUDIT_CLOSED");
            if (origin != null && !identity.equals(origin.storeId())) return Optional.empty();
            try (var query = connection.prepareStatement("""
                    SELECT e.event_seq, e.event_key, e.payload, e.previous_hash, e.event_hash, d.envelope
                    FROM rm_workspace_sql_detail d JOIN rm_audit_event e ON e.event_seq = d.event_seq
                    WHERE e.event_key = ?
                    """)) {
                query.setString(1, id);
                try (var row = query.executeQuery()) {
                    if (!row.next()) return Optional.empty();
                    long sequence = row.getLong("event_seq");
                    String hash = row.getString("event_hash");
                    if (origin != null && (origin.sequence() != sequence || !origin.hash().equals(hash))) return Optional.empty();
                    var event = event(row, sequence, row.getString("previous_hash"));
                    if (!workspaceDetailEvent(event)) throw new IOException("AUDIT_SQL_DETAIL_INVALID");
                    if (scope != null && !scope.includes(Model.JSON.convertValue(event,
                            new com.fasterxml.jackson.core.type.TypeReference<Map<String,Object>>() {}))) return Optional.empty();
                    String plaintext = detailCipher().open(id + "\n" + hash, row.getString("envelope"));
                    return Optional.of(Model.JSON.readValue(plaintext, WorkspaceSqlDetail.class));
                }
            }
        } catch (Exception failure) {
            throw new Unavailable(failure);
        }
    }

    synchronized Map<String,Object> accessAnchor()throws SQLException,IOException{
        try(Statement statement=connection.createStatement();ResultSet row=statement.executeQuery("SELECT directory_id,directory_version,directory_revision FROM rm_access_anchor WHERE id=1")){
            if(!row.next())throw new IOException("ACCOUNT_AUDIT_ANCHOR_MISSING");Map<String,Object> result=new LinkedHashMap<>();result.put("identity",row.getString(1));result.put("version",row.getLong(2));result.put("revision",row.getString(3));return result;
        }
    }
    static boolean workspaceExecution(Event value) {
        return value.operationHash != null && value.sql != null && value.sql.elapsedMillis() != null
                && ("HTTP_END".equals(value.kind) && "EXECUTE_NATIVE_SQL".equals(value.action)
                    || "CONNECTION_QUERY_FINISHED".equals(value.kind) && "EXECUTE_CONNECTION_QUERY".equals(value.action));
    }

    static boolean workspaceDetailEvent(Event value) {
        if (workspaceExecution(value)) return true;
        if (value.sql == null || !"WORKSPACE_WRITE_FINISHED".equals(value.kind)) return false;
        if ("PROPOSE_WORKSPACE_WRITE".equals(value.action)) return "WORKSPACE_WRITE_PROPOSED".equals(value.code);
        return value.sql.elapsedMillis() != null && ("EXECUTE_WORKSPACE_WRITE".equals(value.action)
                || "EXECUTE_DIRECT_WORKSPACE_WRITE".equals(value.action) || "EXECUTE_DDL_WORKSPACE_WRITE".equals(value.action));
    }

    List<WorkspaceEntry> workspaceHistory(String scope) throws Unavailable {
        return List.copyOf(workspaceEvents(scope).values());
    }

    static WorkspaceEntry historyEntry(Event value) {
        var sql = value.sql;
        return new WorkspaceEntry(value.at, sql.statement(), sql.outcome(), sql.elapsedMillis(),
                sql.returnedRows(), sql.affectedRows(), sql.truncated(), value.code, sql.sqlState());
    }

    synchronized Map<String,WorkspaceEntry> workspaceEvents(String scope) throws Unavailable {
        try {
            if (closed) throw new IOException("AUDIT_CLOSED");
            var entries = new LinkedHashMap<String,WorkspaceEntry>();
            try (PreparedStatement query=connection.prepareStatement("""
                    SELECT e.event_seq, e.event_key, e.payload, e.previous_hash, e.event_hash
                    FROM rm_workspace_history h JOIN rm_audit_event e ON e.event_seq = h.event_seq
                    WHERE h.scope_hash = ? ORDER BY h.event_seq DESC LIMIT 20
                    """)) {
                query.setString(1,scope);
                try (ResultSet rows=query.executeQuery()) {
                    while (rows.next()) {
                        Event value = event(rows,rows.getLong("event_seq"),rows.getString("previous_hash"));
                        if (!workspaceExecution(value) || !scope.equals(value.operationHash))
                            throw new IOException("AUDIT_WORKSPACE_INDEX_INVALID");
                        entries.put(value.id,historyEntry(value));
                    }
                }
            }
            return entries;
        } catch (Exception failure) { throw new Unavailable(failure); }
    }
    synchronized Map<String,Object> page(long after,long through,int limit)throws Unavailable{
        try{
            if(closed)throw new IOException("AUDIT_CLOSED");head();
            if(after<0||through<0||limit<1||limit>1000)throw new IllegalArgumentException("AUDIT_QUERY_INVALID");
            if(after>0&&after<anchor)throw new TaskService.Conflict("AUDIT_HISTORY_EXPIRED");
            long begin=Math.max(after,anchor),end=through==0?last:through;if(end>last||begin>end)throw new TaskService.Conflict("AUDIT_HISTORY_CHANGED");
            String previous=anchorHash;if(begin>anchor)try(PreparedStatement find=connection.prepareStatement("SELECT event_hash FROM rm_audit_event WHERE event_seq=?")){find.setLong(1,begin);try(ResultSet row=find.executeQuery()){if(!row.next())throw new IOException("AUDIT_CHAIN_INVALID");previous=row.getString(1);}}
            String throughHash=end==last?lastHash:anchorHash;
            if(end>anchor&&end!=last)try(PreparedStatement find=connection.prepareStatement("SELECT event_hash FROM rm_audit_event WHERE event_seq=?")){find.setLong(1,end);try(ResultSet row=find.executeQuery()){if(!row.next())throw new IOException("AUDIT_CHAIN_INVALID");throughHash=row.getString(1);}}
            String firstPrevious=previous;List<Map<String,Object>> events=new ArrayList<>();long next=begin;
            try(PreparedStatement query=connection.prepareStatement("SELECT * FROM rm_audit_event WHERE event_seq>? AND event_seq<=? ORDER BY event_seq LIMIT ?")){
                query.setLong(1,begin);query.setLong(2,end);query.setInt(3,limit);try(ResultSet rows=query.executeQuery()){while(rows.next()){Event item=event(rows,next+1,previous);next=item.sequence;previous=rows.getString("event_hash");Map<String,Object> row=Model.JSON.readValue(rows.getString("payload"),LinkedHashMap.class);row.put("previousHash",rows.getString("previous_hash"));row.put("hash",previous);events.add(row);}}
            }
            if(next<end&&events.size()<limit)throw new IOException("AUDIT_CHAIN_INVALID");
            Map<String,Object> result=new LinkedHashMap<>();result.put("storeId",identity);result.put("events",events);result.put("after",begin);result.put("through",end);result.put("throughHash",throughHash);result.put("next",next<end?next:null);result.put("anchorSequence",anchor);result.put("anchorHash",anchorHash);result.put("previousHash",firstPrevious);result.put("lastSequence",last);result.put("lastHash",lastHash);result.put("retentionEvents",retention);return result;
        }catch(TaskService.Conflict|IllegalArgumentException failure){throw failure;}catch(Exception failure){throw new Unavailable(failure);}
    }
    synchronized Map<String,Object> auditTimeline(String before, int limit, Map<String,String> filters) throws Unavailable {
        return auditTimeline(before,limit,filters,null);
    }
    synchronized Map<String,Object> auditTimeline(String before, int limit, Map<String,String> filters,
                                                 AuditProjection scope) throws Unavailable {
        try {
            if (closed) throw new IOException("AUDIT_CLOSED");
            head();
            var history = new AuditSearch.History(identity,anchor,last,retention);
            var index = scope != null && scope.tenant() == null ? PLATFORM.timeline : switch (filters.getOrDefault("type", "")) {
                case "SQL_EXECUTION" -> SQL.timeline;
                case "WORKSPACE_CHANGE" -> CHANGES.timeline;
                default -> timeline;
            };
            return AuditSearch.dateOrder(history, (through, cutoff, count) ->
                    index.read(connection, through, cutoff, count, false, this::event),
                    before, limit, filters, scope);
        } catch (TaskService.Conflict | IllegalArgumentException rejection) {
            throw rejection;
        } catch (Exception failure) {
            throw new Unavailable(failure);
        }
    }
    @Override public synchronized void close()throws IOException{if(!closed){closed=true;try{connection.close();}catch(SQLException failure){throw new Unavailable(failure);}}}
}
