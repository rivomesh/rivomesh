# Redis Streams source

[中文](../zh-CN/redis-streams-source.md)

The current Redis Streams source profile lands one stream in PostgreSQL. Local native acceptance covers Redis 7.4.2 on its original AOF volume and PostgreSQL 17.12. The source uses a direct writable Redis endpoint with AOF enabled and `maxmemory-policy noeviction`. The task requires an existing stream with at least its first retained record. Keep that record and the stream's remaining history throughout the lifetime of the task.

1. Create a **Redis Streams** connection with the **Source** role. Enter `redis://host[:port][/database]` and any source-specific credentials. Use `rediss://` with a host-verifiable certificate trusted by the executor JVM when qualified for your environment. The local acceptance uses password authentication on `redis://`.
2. Choose the stream, a task-specific consumer group prefix and one start mode. **Earliest** reads all currently retained records. **Latest** starts after the final observed ID at initial startup. Rivomesh appends a task-generation hash to the prefix and maintains one stable reader in that group.
3. Choose an incremental PostgreSQL target with a separate management schema. Map `redis` to the target schema that will contain `messages`. Create the projected table on first delivery or use a matching existing table.
4. Confirm the source account can read server and replication information, read the eviction setting, inspect the stream and groups, create and read its consumer group, and acknowledge individual entries. Browsing from the console also requires read-only stream discovery. Restrict operations that alter the task's group or retained stream to the administrators responsible for recovery.

The source task's connection reference supplies the URL and credentials. A standalone CLI configuration uses this source block.

```yaml
source:
  type: REDIS_STREAMS
  clusterId: orders-redis
  password: "${REDIS_PASSWORD}"
  redisStreams:
    url: redis://redis:6379/0
    stream: orders
    groupId: rivomesh-orders
    start: EARLIEST
databases: [redis]
```

## Landing and recovery

PostgreSQL stores `source_id`, `stream_name`, `message_id` and `message_fields`. The first three columns identify each original entry. The JSONB field is an ordered array with Base64 `name` and `value` values. Raw binary content and duplicate field names stay visible.

The worker calls XACK after writing each entry to the durable journal. If that write fails, Redis retains the entry in the group's pending list. A successor on the original journal processes pending entries before consuming newer IDs. If the worker lost an acknowledgement response after journaling, the successor uses the durable ID and clears the corresponding pending entry. PostgreSQL has an independent transactional receipt, so a database outage can leave acknowledged Redis records queued for delivery. [Redis XREADGROUP](https://redis.io/docs/latest/commands/xreadgroup/) · [Redis XACK](https://redis.io/docs/latest/commands/xack/)

- `REDIS_SOURCE_RETENTION_CHANGED` or `REDIS_SOURCE_STREAM_IDENTITY_CHANGED` means the stream no longer agrees with the stored resume boundary. Preserve the original journal and inspect the stream, group and AOF data. Restore its history or approve a new task with a reviewed start boundary.
- `REDIS_SOURCE_GROUP_HISTORY_GAP` or `REDIS_SOURCE_PENDING_HISTORY_UNAVAILABLE` means the native group cannot prove all records at the stored cut are available. Review pending entries and restore from the original history before retrying. Avoid manually acknowledging entries, resetting the group ID, deleting entries or applying `MAXLEN` or `XTRIM` to the active stream.
- `REDIS_SOURCE_PERSISTENT_STREAM_REQUIRED` indicates the stream is missing, has a different key type or has an expiry. Reuse the original persistent stream.
- Redis Cluster and Sentinel discovery, cross-host failover and targets beyond this PostgreSQL profile require separate acceptance.

The reproducible native case verifies binary fields, pre-ack journal failure, original pending replay, PostgreSQL outage, worker replacement with the original journal, Redis restart on AOF and retention refusal. [Native fixture](../../tests/redis-ingress-run.py)
