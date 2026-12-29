package io.github.rivomesh.cdc;

import redis.clients.jedis.Jedis;
import java.util.List;

/** Redis 7+ only. Single authorized UTF-8 string key, no script input from the caller. */
final class RedisWorkspaceChange {
    private RedisWorkspaceChange() {}

    private static final String REPLACE = """
            if redis.call('TYPE',KEYS[1]).ok ~= 'string' then return 0 end
            if redis.call('PEXPIRETIME',KEYS[1]) ~= tonumber(ARGV[1]) then return 0 end
            if redis.call('GET',KEYS[1]) ~= ARGV[2] then return 0 end
            if redis.call('SET',KEYS[1],ARGV[3],'XX','KEEPTTL') then return 1 end
            return 0
            """;

    static boolean replace(Jedis db, String key, String expected, long expireAt, String replacement) {
        if (key.isEmpty() || key.length()>512 || expected.length()>16384 || replacement.length()>16384
                || expireAt < -1 || expireAt > 9007199254740991L)
            throw new IllegalArgumentException("WORKSPACE_CHANGE_INVALID");
        return Long.valueOf(1).equals(db.eval(REPLACE,List.of(key),
                List.of(Long.toString(expireAt),expected,replacement)));
    }
}
