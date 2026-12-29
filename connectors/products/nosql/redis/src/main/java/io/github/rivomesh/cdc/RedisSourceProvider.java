package io.github.rivomesh.cdc;

import io.github.rivomesh.api.TaskScope;
import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.api.DatabaseSourceProvider;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.ConnectorCapability;
import io.github.rivomesh.api.DataWorkspaceProvider;
import io.github.rivomesh.api.NativeSnapshotProvider.CatalogEvidence;
import io.github.rivomesh.api.NativeSnapshotProvider.ConsoleHints;
import io.github.rivomesh.api.NativeSnapshotProvider.LocalizedText;
import io.github.rivomesh.api.NativeSnapshotProvider.Login;

import redis.clients.jedis.exceptions.JedisConnectionException;
import redis.clients.jedis.exceptions.JedisDataException;

import java.util.List;
import java.util.Map;

public final class RedisSourceProvider implements DatabaseSourceProvider<DatabaseSourceProvider.NativeSettings>, DataWorkspaceProvider, io.github.rivomesh.api.CaptureProvider {
    @Override public Map<String,Factory> captureFactories(){
        return Map.of("APPEND_FEED",c->capture(c,false),RedisPsyncSource.ROUTE,c->capture(c,true));
    }
    private SourceAdapter capture(io.github.rivomesh.api.CaptureProvider.Context context,boolean nativeLog)throws Exception{
        var selection=context.settings();
        var login=selection.login();
        var settings=new RedisKeyValueSource.Settings(selection.clusterId(),login.endpoint(),login.username(),
                login.credential(),selection.expectedVersion());
        if(nativeLog)return new RedisPsyncSource(settings,context.maxRows());
        return published(settings,context.maxRows(),selection.sameProduct());
    }
    @Override public String publishedChangeProtocol(){return PublishedBatchFeed.PROTOCOL;}

    @Override
    public String product() {
        return RedisKeyValueSource.TYPE;
    }

    @Override
    public Class<NativeSettings> settingsType() {
        return NativeSettings.class;
    }

    @Override
    public String validate(NativeSettings settings, int maximumRows) {
        var connection = connection(settings);
        if (connection == null || connection.clusterId() == null
                || !connection.clusterId().matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}") || !settings.singlePrimary())
            throw new IllegalArgumentException("REDIS_SOURCE_CONFIGURATION_INVALID");
        RedisKeyValueSource.address(connection.endpoint());
        String database = RedisKeyValueSource.DATABASE;
        if (!settings.databases().equals(List.of(database)) || !settings.tables().isEmpty()
                && !settings.tables().equals(Map.of(database, List.of(RedisKeyValueSource.TABLE))))
            throw new IllegalArgumentException("REDIS_SOURCE_DATABASE_SCOPE_INVALID");
        return null;
    }

    @Override
    public SourceAdapter open(NativeSettings settings, DatabaseSourceProvider.Context context) throws Exception {
        var login=connection(settings);
        return settings.streaming()?published(login,context.maximumRows(),context.sameProduct())
                :new RedisKeyValueSource(login,context.sameProduct());
    }

    private static SourceAdapter published(RedisKeyValueSource.Settings settings,int limit,boolean original)throws Exception{
        var source=new RedisKeyValueSource(settings,original);
        try {
            return source.publishedChanges(settings.clusterId(),limit);
        } catch(Exception failure) {
            source.close();
            throw failure;
        }
    }

    private static RedisKeyValueSource.Settings connection(NativeSettings settings) {
        return settings.endpoint() == null ? null : new RedisKeyValueSource.Settings(settings.clusterId(),
                settings.endpoint(), settings.username(), settings.credential(), settings.expectedVersion());
    }

    @Override public CatalogEvidence catalogEvidence(ConnectorCapability.Role role) {
        return switch (role) {
            case SOURCE -> new CatalogEvidence(ConnectorCapability.Status.VERIFIED,
                    "Verified Redis 7.4.2 standalone string snapshots to PostgreSQL 17 using an ACL reader. Legacy tasks use a frozen baseline and published rm_feed_redis_strings entries. Explicit PSYNC requires a dedicated non-cluster primary (optional replica), one logical database of strings or hashtable-encoded hashes, replication privileges and private local checkpoint storage. Preserves binary keys, binary values and expiry timestamps. Local and PostgreSQL journals and restart from the saved snapshot were verified.",
                    "已验证使用只读账号从 Redis 7.4.2 单实例全量读取字符串键到 PostgreSQL 17，兼容路径需冻结基线并通过 rm_feed_redis_strings 发布变更。可指定 PSYNC，限专用非集群主库（可带副本），单逻辑库，仅字符串或仅哈希表编码的 Hash，需复制权限和私有断点目录。保留二进制键值和过期时间。支持本地及 PostgreSQL 同步日志，已验证从原快照恢复。",
                    List.of(new ConnectorCapability.Profile("7.4.2", "STANDALONE_STRINGS_POSTGRESQL",
                            List.of(ConnectorCapability.Mode.SNAPSHOT))));
            case SINK -> new CatalogEvidence(ConnectorCapability.Status.VERIFIED,
                    "Verified PostgreSQL 17 full loads and changes to JSON row keys on Redis 7.4.2 standalone. Includes AOF restart, commit recovery, and local or PostgreSQL journal storage.",
                    "已验证 PostgreSQL 17 全量及增量写入 Redis 7.4.2 单实例 JSON 键值，以及 AOF 重启、回执恢复、本地和 PostgreSQL 同步日志。",
                    List.of(new ConnectorCapability.Profile("7.4.2", "STANDALONE_AOF_POSTGRESQL_KEYED_TABLES",
                            List.of(ConnectorCapability.Mode.SNAPSHOT, ConnectorCapability.Mode.INCREMENTAL))));
            case JOURNAL -> null;
        };
    }

    @Override public ConsoleProfile consoleProfile() {
        var labels = Map.of(
                "endpointHelp", new LocalizedText("填写 redis:// 或 rediss:// 地址，末尾的数字是 Redis 逻辑库号。",
                        "Use a redis:// or rediss:// endpoint. The trailing number is the Redis logical database."),
                "workspaceHelp", new LocalizedText("只读 Redis 命令。使用 JSON 提交 scan、get、type、ttl、exists 或长度查询。扫描下一页时使用返回的 cursor。",
                        "Read-only Redis commands. Submit scan, get, type, ttl, exists or a length command in JSON. Use the returned cursor to continue scanning."),
                "sourceRequirements", new LocalizedText("PSYNC 可单独配置 Hash 模式，要求专用主库、单逻辑库、哈希表编码，写入 redis_hashes。默认按连接地址中的数据库编号读取全部字符串键，写入 PostgreSQL 的 redis_strings 表。保留键值字节和过期时间。支持 Redis 7.4 单实例、最多 10,000 个键，单值上限 256 KiB，键值合计上限 4 MiB。",
                        "PSYNC hash mode requires a dedicated primary, one database and hashtable encoding. It writes redis_hashes. By default, read all string keys in the logical database from the connection and save them in PostgreSQL as redis_strings. Key and value bytes and expiry are preserved. Redis 7.4 standalone, up to 10,000 keys, 256 KiB per value and 4 MiB total."),
                "targetMapping", new LocalizedText("目标键前缀", "Destination key prefix"),
                "targetHelp", new LocalizedText("每条源记录写为一个 JSON 键值。目标必须启用 AOF、每次写入同步落盘并关闭淘汰。",
                        "Each source row becomes a JSON string. The destination requires AOF, fsync on every write and no eviction."));
        var hints = new ConsoleHints("redis://redis.example:6379/0", List.of("redis://", "rediss://"), true,
                null, null, "{ \"operation\": \"scan\", \"cursor\": \"0\" }", labels, Map.of());
        return new ConsoleProfile("Redis", "NOSQL", "META-INF/rivomesh/redis/logo.png",
                "POSTGRESQL", true, "", hints);
    }

    @Override public void validateEndpoint(String endpoint) { RedisKeyValueWorkspace.validateEndpoint(endpoint); }

    @Override public String probe(Login login) throws SyncFailure {
        return RedisKeyValueWorkspace.probe(login.endpoint(), login.username(), login.credential());
    }

    @Override public String failureCode(Throwable error) {
        if (error instanceof SyncFailure sync && "REDIS_WORKSPACE".equals(sync.stage)) return sync.code;
        if (error instanceof JedisDataException && error.getMessage() != null
                && error.getMessage().matches("(?is)^(NOAUTH|WRONGPASS|NOPERM).*")) return "CONNECTION_AUTHENTICATION_REJECTED";
        return error instanceof JedisConnectionException ? "CONNECTION_NETWORK_UNAVAILABLE" : null;
    }


    @Override public java.util.Set<ReadSurface> readSurfaces() {
        return java.util.Set.of(ReadSurface.COLLECTION_VALUES_V1, ReadSurface.INSTANCE_METRICS_V1, ReadSurface.SLOW_LOG_V1,
                ReadSurface.LOGICAL_DATABASES_V1);
    }

    @Override public Preview query(Login login, JsonNode input, int limit) throws SyncFailure {
        var result = RedisKeyValueWorkspace.query(login.endpoint(), login.username(), login.credential(), input, limit);
        return new Preview(result.columns(), result.rows(), result.truncated());
    }

    @Override
    public void validateTask(TaskScope.Source scope) {
        if (scope.targets().stream().anyMatch(target -> target == null || !java.util.Set.of("POSTGRESQL","REDIS").contains(target.engine())
                || target.mode() != TaskScope.Mode.SNAPSHOT_ONLY && target.mode() != TaskScope.Mode.SNAPSHOT_AND_INCREMENTAL || target.reuseBusinessStructure()) || scope.targets().stream().map(TaskScope.Target::product).distinct().count()>1)
            throw new IllegalArgumentException("REDIS_SOURCE_POSTGRESQL_SNAPSHOT_REQUIRED");
    }
}
