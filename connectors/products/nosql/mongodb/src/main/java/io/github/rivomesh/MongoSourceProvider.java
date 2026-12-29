package io.github.rivomesh;

import io.github.rivomesh.api.TaskScope;
import io.github.rivomesh.api.DatabaseSourceProvider;
import io.github.rivomesh.api.DataWorkspaceProvider;
import io.github.rivomesh.api.ConnectorCapability;
import io.github.rivomesh.api.NativeSnapshotProvider.CatalogEvidence;
import io.github.rivomesh.api.NativeSnapshotProvider.ConsoleHints;
import io.github.rivomesh.api.NativeSnapshotProvider.LocalizedText;
import io.github.rivomesh.api.AnalyticalCatalog;
import io.github.rivomesh.api.NativeSnapshotProvider.CatalogSelection;
import io.github.rivomesh.api.NativeSnapshotProvider.Login;
import io.github.rivomesh.cdc.MongoConnections;
import io.github.rivomesh.cdc.MongoTableStructure;
import io.github.rivomesh.cdc.MongoWorkspace;
import io.github.rivomesh.cdc.SourceAdapter;
import com.fasterxml.jackson.databind.JsonNode;
import com.mongodb.MongoSecurityException;
import com.mongodb.MongoTimeoutException;
import java.util.List;
import java.util.Map;
import io.github.rivomesh.MongoSnapshotSource.Settings;

public final class MongoSourceProvider implements DatabaseSourceProvider<DatabaseSourceProvider.NativeSettings>, DataWorkspaceProvider {
    @Override
    public String product() {
        return MongoSnapshotSource.TYPE;
    }

    @Override
    public Class<NativeSettings> settingsType() {
        return NativeSettings.class;
    }

    @Override
    public String validate(NativeSettings settings, int maximumRows) {
        MongoSnapshotSource.validate(nativeSettings(settings, maximumRows));
        return null;
    }

    @Override
    public SourceAdapter open(NativeSettings settings, Context context) throws SyncFailure {
        return new MongoSnapshotSource(nativeSettings(settings, context.maximumRows()), context.generation(),context.sameProduct());
    }

    private static Settings nativeSettings(NativeSettings settings, int maximumRows) {
        return new Settings(settings.clusterId(), settings.endpoint(), settings.username(), settings.credential(),
                settings.databases(), settings.tables(), settings.singlePrimary(), settings.streaming(), maximumRows);
    }

    @Override public CatalogEvidence catalogEvidence(ConnectorCapability.Role role) {
        return switch (role) {
            case SOURCE -> new CatalogEvidence(ConnectorCapability.Status.VERIFIED,
                    "MongoDB 8.0: selected replica-set collections to PostgreSQL using canonical Extended JSON. Verified a shared snapshot cut, transaction-preserving change capture with pre- and post-images, and Worker restart from the journaled resume token.",
                    "MongoDB 8.0 已验证副本集选定集合全量和增量到 PostgreSQL。使用统一全量起点和规范扩展 JSON，基于前后镜像保留事务边界，Worker 重启可从日志中的令牌续传。",
                    List.of(evidence("REPLICA_SET_SELECTED_COLLECTIONS", ConnectorCapability.Mode.SNAPSHOT),
                            evidence("REPLICA_SET_PRE_POST_IMAGES_POSTGRESQL",
                                    ConnectorCapability.Mode.SNAPSHOT, ConnectorCapability.Mode.INCREMENTAL)));
            case SINK -> new CatalogEvidence(ConnectorCapability.Status.VERIFIED,
                    "Verified PostgreSQL 17 keyed tables to MongoDB 8.0 BSON collections, with full loads, transactional changes, pause fencing and commit recovery. Use local or PostgreSQL journal storage.",
                    "已验证 PostgreSQL 17 有主键的表全量及增量写入 MongoDB 8.0 集合，支持事务回执、暂停隔离与提交恢复。同步日志可使用本地存储或 PostgreSQL。",
                    List.of(evidence("REPLICA_SET_POSTGRESQL_KEYED_TABLES",
                            ConnectorCapability.Mode.SNAPSHOT, ConnectorCapability.Mode.INCREMENTAL)));
            case JOURNAL -> null;
        };
    }

    private static ConnectorCapability.Profile evidence(String topology, ConnectorCapability.Mode... modes) {
        return new ConnectorCapability.Profile("8.0", topology, List.of(modes));
    }

    @Override public ConsoleProfile consoleProfile() {
        var labels = Map.ofEntries(
                Map.entry("sourceRequirements", new LocalizedText("从 MongoDB 副本集选择集合。目标使用 PostgreSQL，文档以扩展 JSON 保存。增量要求 MongoDB 8.0，并为每个集合启用变更前后镜像。", "Select collections in a MongoDB replica set to copy to PostgreSQL as Extended JSON. Change capture requires MongoDB 8.0 and pre- and post-images on every selected collection.")),
                Map.entry("endpointHelp", new LocalizedText("在连接地址中指定数据库和 authSource。账号和密码分别保存。", "Include the database and authSource in the endpoint. Save the username and password separately.")),
                Map.entry("targetReceipt", new LocalizedText("回执集合", "Receipt collection")),
                Map.entry("targetHelp", new LocalizedText("同步有主键的表。连接地址指定目标数据库，每张表写入一个新集合，列值保存在文档的 row 字段。", "Copy tables with primary keys. The connection selects the database. Each table is written to a new collection, with columns in the row field.")),
                Map.entry("workspaceHelp", new LocalizedText("只读 MongoDB 查询。使用 collections 列出集合，或提交 {\"operation\":\"find\",\"collection\":\"名称\",\"equals\":{}} 查询文档。projection 可指定顶层字段数组，默认包含 _id。canonical 设为 true 可保留 BSON 类型。", "Read-only MongoDB queries. Use collections to list collections or submit {\"operation\":\"find\",\"collection\":\"name\",\"equals\":{}} to query documents. Use projection for top-level field names (_id included) and canonical=true for BSON types.")));
        var errors = Map.ofEntries(
                Map.entry("MONGODB_SOURCE_EXPLICIT_COLLECTIONS_REQUIRED", new LocalizedText("请使用连接内的数据库并至少选择一个集合。", "Select at least one collection from the database in the saved connection.")),
                Map.entry("MONGODB_SOURCE_REPLICA_SET_REQUIRED", new LocalizedText("请使用 MongoDB 5.0 或更高版本的副本集连接。", "Use a MongoDB replica set running version 5.0 or newer.")),
                Map.entry("MONGODB_CDC_REPLICA_SET_8_REQUIRED", new LocalizedText("增量需要 MongoDB 8.0 副本集，请使用副本集主节点可达的连接地址。", "Change capture requires MongoDB 8.0 and a connection that can reach the replica-set primary.")),
                Map.entry("MONGODB_CDC_PRIMARY_UNAVAILABLE", new LocalizedText("当前连接没有到达副本集主节点，请检查连接地址和主节点可达性。", "This connection did not reach the replica-set primary. Check the address and primary availability.")),
                Map.entry("MONGODB_SOURCE_BASELINE_REQUIRED", new LocalizedText("请先选择「全量和增量」，任务会在一致性全量完成后衔接增量。", "Choose snapshot and changes to take a consistent baseline before capturing changes.")),
                Map.entry("MONGODB_CDC_TRANSACTION_LIMIT", new LocalizedText("已提交的源事务超过采集限制。请保留当前日志与位点，并用新的全量基线恢复。", "A committed source transaction exceeded the capture limit. Keep the current journal and recover from a new snapshot baseline.")),
                Map.entry("MONGODB_CDC_IMAGES_REQUIRED", new LocalizedText("请让 MongoDB 管理员为每个选中的集合开启 changeStreamPreAndPostImages，再重新检查连接。", "Ask the MongoDB administrator to enable changeStreamPreAndPostImages for each selected collection, then check the connection again.")),
                Map.entry("MONGODB_CDC_DOCUMENT_IMAGE_UNAVAILABLE", new LocalizedText("变更前或变更后的文档镜像已不可用。请核对镜像保留时间，并使用新的全量基线恢复。", "A required document image is unavailable. Check image retention and recover from a new snapshot baseline.")),
                Map.entry("MONGODB_CDC_COLLECTION_OPTIONS_CHANGED", new LocalizedText("采集期间集合配置发生了变化。请检查前后镜像设置和任务的恢复位点。", "Collection options changed during capture. Check image settings and the saved resume position.")),
                Map.entry("MONGODB_SOURCE_IDENTITY_CHANGED", new LocalizedText("副本集或选定集合的标识已变化。请核对连接和集合，重建集合后需要重新做全量。", "The replica set or selected collection identity changed. Verify the connection and use a new snapshot if the collection was recreated.")),
                Map.entry("MONGODB_CDC_HISTORY_EXPIRED", new LocalizedText("MongoDB 已清理恢复位点所需的 oplog。请使用新的全量基线恢复。", "The oplog history required by this resume position expired. Recover from a new snapshot baseline.")),
                Map.entry("MONGODB_CDC_SNAPSHOT_HISTORY_EXPIRED", new LocalizedText("MongoDB 已清理全量起点所需的快照历史。请使用新的全量基线恢复。", "The history required by this snapshot expired. Recover from a new snapshot baseline.")),
                Map.entry("MONGODB_TARGET_DATABASE_MAPPING_REQUIRED", new LocalizedText("请将一个源 Schema 映射到连接地址内的数据库，并填写回执集合名称。", "Map one source schema to the database in the saved connection and name the receipt collection.")),
                Map.entry("MONGODB_TARGET_TABLE_PROFILE_UNSUPPORTED", new LocalizedText("请选择有主键的源表，表名必须可用作目标集合，且与回执集合名称不同。", "Select tables with primary keys and valid collection names distinct from the receipt collection.")),
                Map.entry("MONGODB_TARGET_COLLECTION_IN_USE", new LocalizedText("目标集合已存在或归属无法确认。请核对任务的回执集合，或选择独立的目标数据库。", "A target collection already exists or its ownership is unverified. Check the receipt collection or choose a dedicated database.")),
                Map.entry("MONGODB_TARGET_COLLECTION_REPLACED", new LocalizedText("目标集合的标识发生变化。请恢复原集合，或选择新目标后重新进行全量。", "The target collection identity changed. Restore the original collection or take a fresh snapshot to a new destination.")),
                Map.entry("MONGODB_TARGET_RECEIPT_MISSING", new LocalizedText("目标回执缺失。请核对原回执集合与日志。", "The target receipt is missing. Check the original receipt collection and journal.")),
                Map.entry("MONGODB_TARGET_PERMISSION_DENIED", new LocalizedText("请核对账号是否可以列出、创建和读写目标数据库内的集合。", "Check collection list, create, read and write permissions on the destination database.")),
                Map.entry("MONGODB_TARGET_REPLICA_SET_8_REQUIRED", new LocalizedText("目标端需要 MongoDB 8.0 副本集。", "The destination requires a MongoDB 8.0 replica set.")),
                Map.entry("MONGODB_SOURCE_PERMISSION_DENIED", new LocalizedText("请检查连接账号对源数据库的 listCollections、find 和 changeStream 权限。", "Check listCollections, find and changeStream privileges on the source database.")));
        var hints = new ConsoleHints("mongodb://127.0.0.1:27017/application?authSource=admin",
                List.of("mongodb://", "mongodb+srv://"), true, null, null,
                "{ \"operation\": \"collections\" }", labels, errors);
        return new ConsoleProfile("MongoDB", "NOSQL", "META-INF/rivomesh/mongodb/logo.png", "POSTGRESQL",
                true, "^mongodb(?:[+]srv)?://[^/?#]+/([^/?#]+)", hints);
    }

    @Override public void validateEndpoint(String endpoint) { MongoConnections.address(endpoint); }

    @Override public String probe(Login login) {
        MongoWorkspace.probe(login);
        return "CONNECTION_REACHABLE";
    }

    @Override public String failureCode(Throwable failure) {
        if (failure instanceof MongoSecurityException) return "CONNECTION_AUTHENTICATION_REJECTED";
        return failure instanceof MongoTimeoutException ? "CONNECTION_TIMEOUT" : null;
    }

    @Override public Preview query(Login login, JsonNode input, int limit) {
        return queryScoped(login, input, limit, java.util.Set.of());
    }

    @Override public java.util.Set<ReadSurface> readSurfaces() {
        return java.util.Set.of(ReadSurface.DOCUMENT_INDEXES_V1, ReadSurface.DOCUMENT_GROUPS_V1);
    }

    @Override public Preview queryScoped(Login login, JsonNode input, int limit, java.util.Set<ReadSurface> enabled) {
        String op = DataWorkspaceProvider.requiredText(input, "operation");
        if (op.equals("indexes") && !enabled.contains(ReadSurface.DOCUMENT_INDEXES_V1)
                || op.equals("groupSample") && !enabled.contains(ReadSurface.DOCUMENT_GROUPS_V1))
            throw new SecurityException("FORBIDDEN");
        var result = MongoWorkspace.query(login, input, limit);
        return new Preview(result.columns(), result.rows(), result.truncated());
    }

    @Override public List<AnalyticalCatalog.Item> catalog(Login login, CatalogSelection selection) {
        return MongoWorkspace.catalog(login, selection);
    }

    @Override public List<String> tables(Login login, String namespace, List<String> selected,
                                         String excluded, String after, int limit) {
        return MongoTableStructure.tables(login, namespace, selected, excluded, after, limit);
    }

    @Override public Map<String, Object> describe(Login login, String namespace, String table, String excluded) {
        return MongoTableStructure.describe(login, namespace, table, excluded);
    }

    @Override
    public void validateTask(TaskScope.Source scope) {
        if (scope.targets().stream().anyMatch(target -> target != null && target.mode() == TaskScope.Mode.INCREMENTAL_ONLY))
            throw new IllegalArgumentException("MONGODB_SOURCE_BASELINE_REQUIRED");
        if (!scope.snapshotOnly() && scope.maximumRows() < 1)
            throw new IllegalArgumentException("MONGODB_SOURCE_CONFIGURATION_INVALID");
        if (scope.targets().stream().anyMatch(target -> target == null || !java.util.Set.of("POSTGRESQL","MONGODB").contains(target.engine())) || scope.targets().stream().map(TaskScope.Target::engine).distinct().count()>1)
            throw new IllegalArgumentException("MONGODB_SOURCE_POSTGRESQL_TARGET_REQUIRED");
    }
}
