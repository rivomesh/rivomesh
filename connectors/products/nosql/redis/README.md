# Redis key-value connector

This module supplies the `REDIS` key-value source and target and the read-only workspace. It builds as `rivomesh-redis-target` and is part of the default distribution.

- The source profile snapshots strings from one standalone Redis 7.4 logical database. The endpoint selects the logical database. The projected `redis.redis_strings` table stores binary keys and values and preserves absolute expiry times. Tasks write a snapshot to PostgreSQL.
- The target profile applies a snapshot and changes from keyed PostgreSQL tables to Redis row keys. It verifies the target's native ownership and receipts when resuming.
- The workspace uses the saved connection revision and role. It provides bounded reads such as `scan`, `get`, `type` and `ttl`.

`REDIS_STREAMS` uses separately configured message-stream roles and offsets.

## Verification

The source migration test uses Redis 7.4.2 and PostgreSQL 17.12. It captures a snapshot with the previous artifact and completes delivery with the candidate using the same H2 or PostgreSQL journal. It also verifies source preflight errors, preserved binary and empty values, expiration, original snapshot receipts and the saved connection's workspace.

```sh
python3 tests/redis-source-provider.py --java <java-21> --previous <previous-jar> \
  --core <candidate-jar> --output <new-directory>
```

[Source migration fixture](../../../../tests/redis-source-provider.py) · [Target migration fixture](../../../../tests/redis-target-provider.py)
