package io.github.rivomesh.cdc;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.PipelineConfig;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.time.Duration;
import java.util.UUID;
import java.util.regex.Pattern;

import static io.github.rivomesh.cdc.ClickHouseMaterializer.literal;
import static io.github.rivomesh.cdc.ClickHouseMaterializer.q;
import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.WRITE;

/** Stages a read-only seed from one writable source relation without publishing a business view. */
public final class ClickHouseBackupBaselinePreparation {
    private static final String FORMAT = "CLICKHOUSE_WRITABLE_BACKUP_SEED_V1";
    private static final String VERSION = "25.8.33.6";
    private static final int PLAN_LIMIT = 16 * 1024;
    private static final int DDL_LIMIT = 16 * 1024;
    private static final long BACKUP_LOG_WAIT_NANOS = Duration.ofSeconds(12).toNanos();
    private static final String UUID_PATTERN = "[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}";
    private static final String BACKUP_STATUSES = "('CREATING_BACKUP','BACKUP_CREATED','BACKUP_FAILED','BACKUP_CANCELLED')";

    private ClickHouseBackupBaselinePreparation() { }

    public record Original(String database, String table, String uuid, String definitionSha256) { }
    public record Plan(String format, String pipelineFingerprint, String target, String serverUuid,
                       Original original, String seedDatabase, String outputDatabase, String outputTable,
                       String operationId) { }
    public record Review(Plan plan, String planSha256) { }
    public record Capture(String planSha256, Original original, String serverUuid, String operationId,
                          String nativeManifestSha256, String nativeMetadataSha256) { }
    public record Ready(String status, Capture capture, ClickHouseMaterializer.BackupBaseline backupBaseline) { }

    private enum BackupState { ABSENT, PENDING, COMPLETE }

    public static Review plan(PipelineConfig config, String targetId, String database, String table, Path path,
                              String operator, String password) throws Exception {
        var target = target(config, targetId);
        checkNames(target, database, table);
        var backup = target.clickhouse.backupBaseline;
        var route = target.tableRoutes.getFirst();
        try (var client = operator(target, operator, password)) {
            var original = original(client, database, table);
            requireNewOutput(client, route.targetNamespace(), route.targetTable());
            requireMissingDatabase(client, backup.database());
            var plan = new Plan(FORMAT, config.fingerprint(), target.id, server(client), original, backup.database(),
                    route.targetNamespace(), route.targetTable(), UUID.randomUUID().toString());
            byte[] bytes = Codec.JSON.writeValueAsBytes(plan);
            String hash = digest(plan);
            publish(path, bytes);
            return new Review(plan, hash);
        }
    }

    public static Ready prepare(PipelineConfig config, String targetId, Path path, String approvedSha256,
                                String operator, String password) throws Exception {
        var target = target(config, targetId);
        var plan = readPlan(path);
        var backup = target.clickhouse.backupBaseline;
        var route = target.tableRoutes.getFirst();
        checkNames(target, plan.original().database(), plan.original().table());
        if (!digest(plan).equals(approvedSha256) || !config.fingerprint().equals(plan.pipelineFingerprint())
                || !target.id.equals(plan.target()) || !backup.database().equals(plan.seedDatabase())
                || !route.targetNamespace().equals(plan.outputDatabase()) || !route.targetTable().equals(plan.outputTable()))
            throw fail("PLAN_CHANGED");
        Path receiptPath = path.resolveSibling(path.getFileName() + ".seed.json");
        try (var client = operator(target, operator, password)) {
            requireServer(client, plan);
            boolean alreadyMounted = mounted(client, plan);
            Capture retained = existingReceipt(receiptPath);
            if (alreadyMounted && retained == null) throw fail("PREPARATION_RECEIPT_MISSING");
            var backupState = backupState(client, plan);
            if (backupState == BackupState.ABSENT) {
                if (retained != null) throw fail("BACKUP_RECEIPT_MISSING");
                requireNewOutput(client, plan.outputDatabase(), plan.outputTable());
                if (!plan.original().equals(original(client, plan.original().database(), plan.original().table())))
                    throw fail("ORIGINAL_CHANGED");
                var response = row(client, "BACKUP TABLE " + q(plan.original().database()) + "." + q(plan.original().table())
                        + " TO " + storage(plan) + " SETTINGS id=" + literal(plan.operationId()), 2);
                if (!plan.operationId().equals(response.get(0).asText()) || !"BACKUP_CREATED".equals(response.get(1).asText()))
                    throw fail("BACKUP_RECEIPT_CHANGED");
                backupState = BackupState.PENDING;
            }
            if (backupState == BackupState.PENDING) waitForBackupLog(client, plan);
            String metadata = backupMetadata(client, plan);
            String manifest = fileHash(client, file(plan) + "/.backup");
            var capture = new Capture(approvedSha256, plan.original(), plan.serverUuid(), plan.operationId(), manifest, metadata);
            if (retained == null) {
                try {
                    publish(receiptPath, Codec.JSON.writeValueAsBytes(capture));
                } catch (FileAlreadyExistsException concurrent) {
                    retained = existingReceipt(receiptPath);
                    if (retained == null) throw fail("PREPARATION_RECEIPT_MISSING");
                }
            }
            if (retained != null && !capture.equals(retained)) throw fail("PREPARATION_RECEIPT_CHANGED");
            if (!alreadyMounted) {
                forceParent(receiptPath);
                requireNewOutput(client, plan.outputDatabase(), plan.outputTable());
                client.execute("CREATE DATABASE IF NOT EXISTS " + q(plan.seedDatabase()) + " ENGINE=Backup("
                        + literal(plan.original().database()) + "," + storage(plan) + ")");
            }
            if (!mounted(client, plan) || backupState(client, plan) != BackupState.COMPLETE || !manifest.equals(fileHash(client, file(plan) + "/.backup"))
                    || !metadata.equals(backupMetadata(client, plan)))
                throw fail("BACKUP_RECEIPT_CHANGED");
            requireServer(client, plan);
            return new Ready("SEED_READY", capture, backup);
        }
    }

    private static PipelineConfig.Target target(PipelineConfig config, String targetId) {
        var selected = config.targets.stream().filter(item -> item.id.equals(targetId)).findFirst()
                .orElseThrow(() -> fail("TARGET_NOT_FOUND"));
        if (selected.product != TargetProduct.CLICKHOUSE || selected.clickhouse == null
                || selected.clickhouse.backupBaseline == null || selected.clickhouse.keeperReplicas != 0
                || selected.effectiveSyncMode() != PipelineConfig.SyncMode.INCREMENTAL_ONLY
                || !"MYSQL".equals(config.effectiveSourceType()) || !selected.explicitTablesOnly
                || selected.tableRoutes.size() != 1 || selected.tableRoutes.getFirst().sharded())
            throw fail("PROFILE_UNSUPPORTED");
        return selected;
    }

    private static void checkNames(PipelineConfig.Target target, String database, String table) {
        ClickHouseExistingBaseline.checkNames(database, table);
        var backup = target.clickhouse.backupBaseline;
        var route = target.tableRoutes.getFirst();
        ClickHouseExistingBaseline.checkNames(backup.database(), backup.table());
        ClickHouseExistingBaseline.checkNames(route.targetNamespace(), route.targetTable());
        if (!table.equals(backup.table()) || database.equals(backup.database())
                || backup.database().equals(route.targetNamespace()) || backup.database().equals(target.metadataSchema)
                || database.equals(route.targetNamespace()) && table.equals(route.targetTable()))
            throw fail("NAMESPACE_COLLISION");
    }

    private static ClickHouseHttpClient operator(PipelineConfig.Target target, String username, String password) throws Exception {
        if (username == null || username.isBlank() || password == null || password.isBlank()
                || username.equals(target.username)) throw fail("SEPARATE_OPERATOR_REQUIRED");
        var settings = PipelineConfig.clickHouseHttp(target);
        settings.username = username;
        settings.password = password;
        return new ClickHouseHttpClient(settings);
    }

    private static String server(ClickHouseHttpClient client) throws Exception {
        var row = row(client, "SELECT version(),toString(serverUUID())", 2);
        String uuid = row.get(1).asText();
        if (!VERSION.equals(row.get(0).asText()) || !uuid(uuid)) throw fail("PROFILE_UNSUPPORTED");
        return uuid;
    }

    private static void requireServer(ClickHouseHttpClient client, Plan plan) throws Exception {
        if (!plan.serverUuid().equals(server(client))) throw fail("SERVER_CHANGED");
    }

    private static Original original(ClickHouseHttpClient client, String database, String table) throws Exception {
        var observed = row(client, "SELECT toString(t.uuid),t.engine,t.create_table_query,d.engine,t.total_rows,t.total_bytes"
                + " FROM system.tables t INNER JOIN system.databases d ON t.database=d.name WHERE t.database="
                + literal(database) + " AND t.name=" + literal(table), 6);
        String uuid = observed.get(0).asText(), ddl = observed.get(2).asText();
        if (!uuid(uuid) || !"MergeTree".equals(observed.get(1).asText()) || !"Atomic".equals(observed.get(3).asText())
                || ddl.isBlank() || ddl.length() > DDL_LIMIT) throw fail("ORIGINAL_PROFILE_UNSUPPORTED");
        if (!small(observed.get(4), 4096) || !small(observed.get(5), 16L * 1024 * 1024))
            throw fail("ORIGINAL_SIZE_LIMIT");
        return new Original(database, table, uuid, Codec.sha256(ddl));
    }

    private static boolean small(JsonNode node, long maximum) {
        String number = node.asText();
        return number.matches("[0-9]{1,10}") && Long.parseLong(number) <= maximum;
    }

    private static BackupState backupState(ClickHouseHttpClient client, Plan plan) throws Exception {
        String filter = " WHERE (id=" + literal(plan.operationId()) + " OR name=" + literal(storage(plan))
                + ") AND status IN " + BACKUP_STATUSES;
        var active = data(client, "SELECT DISTINCT id,name,toString(status) FROM system.backups" + filter + " LIMIT 8");
        boolean logAvailable = !data(client, "SELECT name FROM system.tables WHERE database='system' AND name='backup_log'").isEmpty();
        var retained = logAvailable
                ? data(client, "SELECT DISTINCT id,name,toString(status) FROM system.backup_log" + filter + " LIMIT 8")
                : Codec.JSON.createArrayNode();
        boolean persisted = validateBackupRows(retained, plan);
        validateBackupRows(active, plan);
        if (persisted) return BackupState.COMPLETE;
        return active.isEmpty() && retained.isEmpty() ? BackupState.ABSENT : BackupState.PENDING;
    }

    private static void waitForBackupLog(ClickHouseHttpClient client, Plan plan) throws Exception {
        long started = System.nanoTime();
        do {
            var state = backupState(client, plan);
            if (state == BackupState.COMPLETE) return;
            Thread.sleep(250);
        } while (System.nanoTime() - started < BACKUP_LOG_WAIT_NANOS);
        throw fail("BACKUP_LOG_PENDING");
    }

    private static boolean validateBackupRows(JsonNode rows, Plan plan) {
        boolean completed = false;
        for (var status : rows) {
            if (status.size() != 3 || !plan.operationId().equals(status.get(0).asText())
                    || !storage(plan).equals(status.get(1).asText())) throw fail("BACKUP_RECEIPT_CHANGED");
            String value = status.get(2).asText();
            if ("BACKUP_CREATED".equals(value)) completed = true;
            else if (!"CREATING_BACKUP".equals(value)) throw fail("BACKUP_TERMINATED");
        }
        return completed;
    }

    private static String backupMetadata(ClickHouseHttpClient client, Plan plan) throws Exception {
        var source = plan.original();
        String path = file(plan) + "/metadata/" + source.database() + "/" + source.table() + ".sql";
        var evidence = row(client, "SELECT substring(data,1," + (DDL_LIMIT + 1) + "),lower(hex(SHA256(data))) FROM "
                + rawFile(path), 2);
        var ddl = evidence.get(0).asText();
        String capturedName = optionalQuotes(source.database()) + "\\." + optionalQuotes(source.table());
        var header = Pattern.compile("^(CREATE TABLE " + capturedName + ") UUID '" + source.uuid() + "'( )").matcher(ddl);
        if (ddl.length() > DDL_LIMIT || !header.find()
                || !source.definitionSha256().equals(Codec.sha256(header.group(1) + header.group(2) + ddl.substring(header.end())))
                || !hash(evidence.get(1).asText())) throw fail("CAPTURED_ORIGINAL_CHANGED");
        return evidence.get(1).asText();
    }

    private static String optionalQuotes(String name) {
        return "(?:" + Pattern.quote(name) + "|" + Pattern.quote(q(name)) + ")";
    }

    private static String fileHash(ClickHouseHttpClient client, String path) throws Exception {
        String digest = row(client, "SELECT lower(hex(SHA256(data))) FROM " + rawFile(path), 1).get(0).asText();
        if (!hash(digest)) throw fail("BACKUP_RECEIPT_CHANGED");
        return digest;
    }

    private static String rawFile(String path) {
        return "file(" + literal(path) + ",'RawBLOB','data String')";
    }

    private static boolean mounted(ClickHouseHttpClient client, Plan plan) throws Exception {
        var database = databases(client, plan.seedDatabase());
        if (database.isEmpty()) return false;
        if (database.size() != 1 || !"Backup".equals(database.get(0).path(0).asText())) throw fail("SEED_COLLISION");
        var seed = row(client, "SELECT name,engine,storage_policy FROM system.tables WHERE database="
                + literal(plan.seedDatabase()) + " LIMIT 2", 3);
        if (!plan.original().table().equals(seed.get(0).asText()) || !"MergeTree".equals(seed.get(1).asText())
                || !("__database_backup_config_" + plan.original().database() + "_" + storage(plan) + ")")
                .equals(seed.get(2).asText())) throw fail("SEED_COLLISION");
        return true;
    }

    private static void requireMissingDatabase(ClickHouseHttpClient client, String name) throws Exception {
        if (!databases(client, name).isEmpty()) throw fail("SEED_COLLISION");
    }

    private static JsonNode databases(ClickHouseHttpClient client, String name) throws Exception {
        return data(client, "SELECT engine FROM system.databases WHERE name=" + literal(name) + " LIMIT 2");
    }

    private static void requireNewOutput(ClickHouseHttpClient client, String database, String table) throws Exception {
        var databases = databases(client, database);
        if (!databases.isEmpty() && (databases.size() != 1 || !"Atomic".equals(databases.get(0).path(0).asText())))
            throw fail("OUTPUT_COLLISION");
        if (!data(client, "SELECT name FROM system.tables WHERE database=" + literal(database) + " AND name="
                + literal(table) + " LIMIT 1").isEmpty()) throw fail("OUTPUT_COLLISION");
    }

    private static JsonNode row(ClickHouseHttpClient client, String sql, int columns) throws Exception {
        var rows = data(client, sql);
        if (rows.size() != 1 || rows.get(0).size() != columns) throw fail("NATIVE_EVIDENCE_MISSING");
        return rows.get(0);
    }

    private static JsonNode data(ClickHouseHttpClient client, String sql) throws Exception {
        return client.query(sql).path("data");
    }

    private static String file(Plan plan) {
        return "rm_seed_" + plan.operationId().replace("-", "");
    }

    private static String storage(Plan plan) {
        return "File(" + literal(file(plan)) + ")";
    }

    private static String digest(Plan plan) { return Codec.sha256(Codec.encode(plan)); }
    private static boolean hash(String value) { return value != null && value.matches("[a-f0-9]{64}"); }
    private static boolean uuid(String value) {
        return value != null && value.matches(UUID_PATTERN) && !value.equals("00000000-0000-0000-0000-000000000000");
    }

    private static Plan readPlan(Path path) throws IOException {
        Plan plan = read(path, Plan.class);
        if (plan == null || !FORMAT.equals(plan.format()) || !hash(plan.pipelineFingerprint())
                || !uuid(plan.serverUuid()) || !uuid(plan.operationId()) || plan.original() == null
                || !uuid(plan.original().uuid()) || !hash(plan.original().definitionSha256())) throw fail("PLAN_INVALID");
        return plan;
    }

    private static Capture existingReceipt(Path path) throws IOException {
        return Files.notExists(path, LinkOption.NOFOLLOW_LINKS) ? null : read(path, Capture.class);
    }

    private static <T> T read(Path path, Class<T> type) throws IOException {
        if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)) throw fail("PLAN_INVALID");
        try (var stream = Files.newInputStream(path)) {
            byte[] bytes = stream.readNBytes(PLAN_LIMIT + 1);
            if (bytes.length > PLAN_LIMIT) throw fail("PLAN_INVALID");
            T result = Codec.JSON.readerFor(type).with(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                    .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .with(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES).readValue(bytes);
            if (result == null) throw fail("PLAN_INVALID");
            return result;
        }
    }

    private static void publish(Path path, byte[] bytes) throws IOException {
        Path destination = path.toAbsolutePath().normalize(), parent = destination.getParent();
        if (parent == null || bytes.length > PLAN_LIMIT) throw fail("PLAN_INVALID");
        Path temporary = Files.createTempFile(parent, ".rm-clickhouse-seed-", ".tmp");
        try {
            try (var file = FileChannel.open(temporary, WRITE)) {
                var content = ByteBuffer.wrap(bytes);
                while (content.hasRemaining()) file.write(content);
                file.force(true);
            }
            Files.createLink(destination, temporary);
        } finally {
            Files.deleteIfExists(temporary);
        }
        forceParent(destination);
    }

    private static void forceParent(Path path) throws IOException {
        Path parent = path.toAbsolutePath().normalize().getParent();
        if (parent == null) throw fail("PLAN_INVALID");
        try (var directory = FileChannel.open(parent, READ)) {
            directory.force(true);
        }
    }

    private static IllegalStateException fail(String suffix) {
        return new IllegalStateException("CLICKHOUSE_WRITABLE_BACKUP_SEED_" + suffix);
    }
}
