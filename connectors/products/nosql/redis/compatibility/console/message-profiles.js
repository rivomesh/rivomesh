(() => {
  const redis = {
    "products": {
      "REDIS_STREAMS": {
        "name": "Redis® Streams",
        "trademark": "connectionRedisTrademark",
        "brand": {
          "logoPath": "/brand/connections/redis.png",
          "website": "https://redis.io/docs/latest/develop/data-types/streams/",
          "name": "Redis® Streams"
        },
        "schemes": [
          "redis",
          "rediss"
        ],
        "source": {
          "group": "redisStreams",
          "namespace": "redis",
          "explorer": "LOCAL_REDIS_STREAMS",
          "endpointExample": "rediss://redis:6379/0",
          "consumerOption": "groupId",
          "consumerLabel": "redisSourceGroup",
          "requirements": "redisSourceRequirements",
          "endpointError": "redisSourceEndpointInvalid",
          "databasePath": true,
          "streamLength": 128,
          "streamPattern": "[A-Za-z][A-Za-z0-9_.:\\-]{0,127}",
          "consumerPattern": "[A-Za-z][A-Za-z0-9_.\\-]{0,62}"
        },
        "destination": {
          "endpointExample": "redis://127.0.0.1:6379/0",
          "gaussCapture": true,
          "defaultGaussCapture": true,
          "retainedReview": true,
          "stream": true
        }
      }
    },
    "messages": {
      "zh": {
        "redisSourceGroup": "任务专用消费组前缀",
        "redisSourceRequirements": "使用已创建的持久 Redis Stream，目标选择 PostgreSQL。RivoMesh 在同步日志成功写入后确认消息，任务重启后继续处理待确认记录。",
        "redisSourceEndpointInvalid": "请输入 Redis 连接地址，例如 redis://redis:6379/0 或 rediss://redis:6379/0。",
        "REDIS_SOURCE_KEY_LIMIT": "选中的 Redis 逻辑库超过 10,000 个键。请选择较小的源库。",
        "REDIS_SOURCE_SCAN_LIMIT": "Redis 键空间扫描超出安全上限。请选择键空间较小的逻辑库。",
        "REDIS_SOURCE_ROW_LIMIT": "存在超过 512 字节的键名或超过 256 KiB 的值。请选用大小符合要求的源库。",
        "REDIS_SOURCE_BYTES_LIMIT": "字符串键和值合计超过 4 MiB。请选用较小的源库。",
        "REDIS_SOURCE_PERMISSION_DENIED": "请核对 Redis 用户、凭据与逻辑库选择权限。全量读取需要 INFO、EVAL_RO、DBSIZE、SCAN、STRLEN、GET、PEXPIRETIME 和选中逻辑库字符串键的读权限。",
        "REDIS_SOURCE_STANDALONE_74_REQUIRED": "请选择 Redis 7.4 单实例主节点的连接地址。",
        "REDIS_SOURCE_READ_REJECTED": "Redis 拒绝只读快照。请检查源端是否允许运行 EVAL_RO 和字符串读取。",
        "redisKeySourceRequirements": "按连接地址中的数据库编号读取全部字符串键，写入 PostgreSQL 的 redis_strings 表。保留键值字节和过期时间。支持 Redis 7.4 单实例、最多 10,000 个键，单值上限 256 KiB，键值合计上限 4 MiB。",
        "redisTargetPrefix": "目标键前缀",
        "redisTargetHint": "每条源记录写为一个 JSON 键值。目标必须启用 AOF、每次写入同步落盘并关闭淘汰。",
        "connectionRedisTrademark": "Redis® 是 Redis Ltd. 的注册商标，相关权利归 Redis Ltd. 所有。RivoMesh 与 Redis Ltd. 无隶属关系。",
        "connectionRedisKeyEndpointHelp": "填写 redis:// 或 rediss:// 地址，末尾的数字是 Redis 逻辑库号。",
        "REDIS_TARGET_DURABILITY_REQUIRED": "请将目标 Redis 配置为 appendonly yes、appendfsync always、no-appendfsync-on-rewrite no 和 maxmemory-policy noeviction。",
        "REDIS_TARGET_PERMISSION_DENIED": "请核对 Redis 账号的只读配置检查与目标前缀读写权限。",
        "REDIS_TARGET_NAMESPACE_IN_USE": "目标键前缀已有数据。请选择独立前缀，或核对原任务的回执。",
        "REDIS_TARGET_ORIGIN_CHANGED": "Redis 回执归属已变化。请检查原连接、逻辑库与目标键前缀。",
        "REDIS_TARGET_RECEIPT_MISSING": "Redis 目标回执缺失。请核对目标逻辑库的数据与 AOF。",
        "REDIS_TARGET_BATCH_LIMIT": "同步批次超过限制。全量请减小每批行数，已提交的大事务需要新的全量基线。",
        "REDIS_TARGET_KEYED_TABLE_REQUIRED": "请选择带主键且表名可用于键前缀的表。",
        "dataWorkspace_REDIS": "只读 Redis 命令。使用 JSON 提交 scan、get、type、ttl、exists 或长度查询。扫描下一页时使用返回的 cursor。",
        "configurationAdditionProfiles": "支持外部 PostgreSQL 日志与原 PostgreSQL 目标共用数据库和账号的 MySQL 任务。单机本地日志另支持独立 Redis Streams 档案。集群应用还取决于任务所属节点和消息产品档案，以预检结果为准。"
      },
      "en": {
        "redisSourceGroup": "Consumer group prefix for this task",
        "redisSourceRequirements": "Use an existing persistent Redis stream and a PostgreSQL destination. RivoMesh acknowledges messages after journaling and resumes pending entries after restart.",
        "redisSourceEndpointInvalid": "Enter a Redis endpoint such as redis://redis:6379/0 or rediss://redis:6379/0.",
        "REDIS_SOURCE_KEY_LIMIT": "The Redis logical database contains more than 10,000 keys. Choose a smaller source database.",
        "REDIS_SOURCE_SCAN_LIMIT": "The Redis key scan exceeded its iteration limit. Choose a logical database with a smaller keyspace.",
        "REDIS_SOURCE_ROW_LIMIT": "A Redis key exceeds 512 bytes or a value exceeds 256 KiB. Choose a source database within these limits.",
        "REDIS_SOURCE_BYTES_LIMIT": "String keys and values exceed 4 MiB in total. Choose a smaller source database.",
        "REDIS_SOURCE_PERMISSION_DENIED": "Check the Redis user, credentials and logical database access. The snapshot requires INFO, EVAL_RO, DBSIZE, SCAN, STRLEN, GET, PEXPIRETIME and read access to string keys in the selected logical database.",
        "REDIS_SOURCE_STANDALONE_74_REQUIRED": "Choose a Redis 7.4 standalone primary endpoint.",
        "REDIS_SOURCE_READ_REJECTED": "Redis rejected the read-only snapshot. Verify access to EVAL_RO and string reads.",
        "redisKeySourceRequirements": "Read all string keys in the logical database from the connection and save them in PostgreSQL as redis_strings. Key and value bytes and expiry are preserved. Redis 7.4 standalone, up to 10,000 keys, 256 KiB per value and 4 MiB total.",
        "redisTargetPrefix": "Destination key prefix",
        "redisTargetHint": "Each source row becomes a JSON string. The destination requires AOF, fsync on every write and no eviction.",
        "connectionRedisTrademark": "Redis® is a registered trademark of Redis Ltd. All rights therein are reserved to Redis Ltd. RivoMesh is independent of Redis Ltd.",
        "connectionRedisKeyEndpointHelp": "Use a redis:// or rediss:// endpoint. The trailing number is the Redis logical database.",
        "REDIS_TARGET_DURABILITY_REQUIRED": "Configure appendonly yes, appendfsync always, no-appendfsync-on-rewrite no and maxmemory-policy noeviction on the destination.",
        "REDIS_TARGET_PERMISSION_DENIED": "Check read-only Redis configuration and write permissions on the destination key prefix.",
        "REDIS_TARGET_NAMESPACE_IN_USE": "The Redis key prefix is occupied. Use a dedicated prefix or verify the original receipt.",
        "REDIS_TARGET_ORIGIN_CHANGED": "The Redis receipt origin changed. Verify the original connection, logical database and key prefix.",
        "REDIS_TARGET_RECEIPT_MISSING": "The Redis destination receipt is missing. Check the logical database and its AOF.",
        "REDIS_TARGET_BATCH_LIMIT": "The batch exceeded the limit. Reduce the snapshot chunk size. Recover an oversized committed transaction from a new baseline.",
        "REDIS_TARGET_KEYED_TABLE_REQUIRED": "Choose tables with primary keys and names that can be used in Redis keys.",
        "dataWorkspace_REDIS": "Read-only Redis commands. Submit scan, get, type, ttl, exists or a length command in JSON. Use the returned cursor to continue scanning.",
        "configurationAdditionProfiles": "Supported MySQL tasks use an external PostgreSQL journal that shares the database and account with the original PostgreSQL destinations. Standalone local journals also support a dedicated Redis Streams profile. Cluster apply depends on the task owner and broker profile. Check the preview for the result."
      }
    },
    "dataProducts": {
      "REDIS": {
        "name": "Redis",
        "category": "NOSQL",
        "trademark": "connectionRedisTrademark",
        "brand": {
          "name": "Redis",
          "logoPath": "/brand/connections/redis.png",
          "website": "https://redis.io/"
        },
        "endpointExample": "redis://redis.example:6379/0",
        "source": {
          "namespace": "redis",
          "peer": "POSTGRESQL",
          "requirements": "redisKeySourceRequirements",
          "endpointError": "redisSourceEndpointInvalid",
          "endpointPattern": "^rediss?://(\\[[a-f0-9:.]+\\]|[a-z0-9][a-z0-9._-]*)(?::[0-9]{1,5})?(?:/[0-9]+)?$"
        },
        "destination": {
          "peer": "POSTGRESQL",
          "metadataNamespace": "sync_meta",
          "mappingLabel": "redisTargetPrefix",
          "help": "redisTargetHint",
          "endpointExample": "redis://127.0.0.1:6379/0"
        },
        "workspaceExample": "{ \"operation\": \"scan\", \"cursor\": \"0\" }",
        "workspaceHelp": "dataWorkspace_REDIS",
        "endpointHelp": "connectionRedisKeyEndpointHelp"
      }
    }
  };
  const catalog = window.RivomeshLegacyMessages;
  Object.assign(catalog.products, redis.products);
  Object.assign(catalog.dataProducts, redis.dataProducts);
  for (const locale of Object.keys(redis.messages)) Object.assign(catalog.messages[locale], redis.messages[locale]);
})();
