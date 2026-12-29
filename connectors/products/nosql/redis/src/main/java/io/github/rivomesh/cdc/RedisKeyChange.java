package io.github.rivomesh.cdc;

import com.fasterxml.jackson.databind.DeserializationFeature;
import redis.clients.jedis.Jedis;
import java.util.List;
import java.util.Set;

/** A bounded, single-command mutation. A missing key and a persistent key are distinct versions. */
record RedisKeyChange(String operation, String type, String field, String value) {
    static final String CAPABILITY = "KEY_LIFECYCLE_V1";
    private static final Set<String> TYPES = Set.of("string","hash","list","set","zset");

    static RedisKeyChange parse(String before, String after) {
        try {
            var data = Codec.JSON.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(after);
            if (!data.isArray() || data.size()!=4) throw invalid();
            for (var part : data) if (!part.isTextual()
                    || !java.nio.charset.StandardCharsets.UTF_8.newEncoder().canEncode(part.textValue())) throw invalid();
            String op=data.get(0).textValue(), type=data.get(1).textValue();
            String field=data.get(2).textValue(), value=data.get(3).textValue();
            if (!TYPES.contains(type) || !before.equals(op.equals("CREATE") ? "none" : type)
                    || field.length()>512) throw invalid();
            switch(op) {
                case "RENAME" -> {
                    if (!field.isEmpty() || value.isBlank() || value.length()>512 || value.chars().anyMatch(Character::isISOControl)) throw invalid();
                }
                case "EXPIRE" -> {
                    if (!field.isEmpty() || !value.matches("[1-9][0-9]{0,8}")) throw invalid();
                }
                case "DELETE", "PERSIST" -> {
                    if (!field.isEmpty() || !value.isEmpty()) throw invalid();
                }
                case "CREATE","ADD","REMOVE" -> {
                    if (type.equals("string") && !op.equals("CREATE")) throw invalid();
                    boolean indexed=type.equals("hash") || type.equals("zset");
                    if (indexed == field.isEmpty()) throw invalid();
                    if (op.equals("REMOVE") && indexed && !value.isEmpty()) throw invalid();
                    if (type.equals("zset") && !op.equals("REMOVE") && (!value.matches("-?[0-9]+([.][0-9]+)?([eE][+-]?[0-9]+)?")
                            || !Double.isFinite(Double.parseDouble(value)))) throw invalid();
                }
                default -> throw invalid();
            }
            return new RedisKeyChange(op,type,field,value);
        } catch (java.io.IOException malformed) { throw invalid(); }
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("WORKSPACE_MUTATION_INVALID");
    }

    // Use a server snapshot for all destructive actions, including expiry and list order.
    // Only one mutating command runs, after all preconditions, since Lua errors do not roll back.
    private static final String SCRIPT = """
        local key,op,t,p,v,expected=KEYS[1],ARGV[1],ARGV[2],ARGV[3],ARGV[4],ARGV[5]
        local current=redis.call('TYPE',key).ok
        local version='-1:absent'
        if op=='CREATE' then
          if current~='none' then return false end
        else
          if current~=t then return false end
          local expiry=redis.call('PEXPIRETIME',key)
          if expiry < -1 or expiry > 9007199254740991 or (op=='PERSIST' and expiry==-1) then return false end
          if redis.call('MEMORY','USAGE',key) > 262144 then return false end
          local data=redis.call('DUMP',key)
          if not data or #data>262144 then return false end
          version=string.format('%.0f',expiry)..':'..redis.sha1hex(data)
        end
        if op=='RENAME' and redis.call('EXISTS',KEYS[2])~=0 then return false end
        if op=='ADD' or op=='REMOVE' then
          local remove=op=='REMOVE'
          local exists=false
          local count=0
          if t=='hash' then
            exists=redis.call('HEXISTS',key,p)==1
            count=redis.call('HLEN',key)
          elseif t=='set' then
            exists=redis.call('SISMEMBER',key,v)==1
            count=redis.call('SCARD',key)
          elseif t=='zset' then
            exists=redis.call('ZSCORE',key,p)~=false
            count=redis.call('ZCARD',key)
          elseif t=='list' then
            count=redis.call('LLEN',key)
            if remove then exists=#redis.call('LPOS',key,v,'COUNT',2)==1 end
          else return false end
          if remove~=exists or (remove and count<=1) then return false end
        end
        if expected=='' then return version end
        if version~=expected then return false end
        if op=='DELETE' then return redis.call('DEL',key)
        elseif op=='PERSIST' then return redis.call('PERSIST',key)
        elseif op=='EXPIRE' then return redis.call('EXPIRE',key,v)
        elseif op=='RENAME' then return redis.call('RENAMENX',key,KEYS[2])
        elseif op=='REMOVE' then
          if t=='hash' then return redis.call('HDEL',key,p)
          elseif t=='set' then return redis.call('SREM',key,v)
          elseif t=='zset' then return redis.call('ZREM',key,p)
          else return redis.call('LREM',key,1,v) end
        elseif t=='string' then redis.call('SET',key,v,'NX')
        elseif t=='hash' then redis.call('HSETNX',key,p,v)
        elseif t=='set' then redis.call('SADD',key,v)
        elseif t=='zset' then redis.call('ZADD',key,'NX',v,p)
        else redis.call('RPUSH',key,v) end
        return 1
        """;

    Object run(Jedis db,String key,String expected) {
        var keys=operation.equals("RENAME") ? List.of(key,value) : List.of(key);
        return db.eval(SCRIPT, keys, List.of(operation,type,field,value,expected));
    }

    String command() {
        return switch(operation) {
            case "DELETE" -> "DEL";
            case "RENAME" -> "RENAMENX";
            case "CREATE","ADD" -> switch(type) {
                case "hash" -> "HSETNX";
                case "list" -> "RPUSH";
                case "set" -> "SADD";
                case "zset" -> "ZADD NX";
                default -> "SET NX";
            };
            case "REMOVE" -> switch(type) {
                case "hash" -> "HDEL";
                case "list" -> "LREM 1";
                case "set" -> "SREM";
                default -> "ZREM";
            };
            default -> operation;
        };
    }
}
