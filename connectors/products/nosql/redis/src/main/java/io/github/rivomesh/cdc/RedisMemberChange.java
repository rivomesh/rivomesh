package io.github.rivomesh.cdc;

import redis.clients.jedis.Jedis;
import java.util.List;
import java.util.Set;

/** One existing collection, one conditional command. No caller-provided script or physical DB. */
record RedisMemberChange(String type,String locator,String before,String after) {
    static final String CAPABILITY="MEMBER_REPLACE_V1";
    private static IllegalArgumentException invalid(){return new IllegalArgumentException("WORKSPACE_MUTATION_INVALID");}

    static RedisMemberChange parse(String original,String replacement) {
        var a=tuple(original);
        var b=tuple(replacement);
        var type=a.get(0);
        var locator=a.get(1);
        if(!type.equals(b.get(0)) || !locator.equals(b.get(1)) || a.get(2).equals(b.get(2))
                || locator.isEmpty() || locator.length()>512) throw invalid();
        switch(type) {
            case "hash" -> { }
            case "list" -> { if(!locator.matches("0|[1-9][0-9]{0,3}"))throw invalid(); }
            case "set" -> { if(!Set.of("0","1").containsAll(List.of(a.get(2),b.get(2))))throw invalid(); }
            case "zset" -> {
                for(String score:List.of(a.get(2),b.get(2))) {
                    if(!score.matches("-?[0-9]+([.][0-9]+)?([eE][+-]?[0-9]+)?")
                            || !Double.isFinite(Double.parseDouble(score)))throw invalid();
                }
                if(Double.parseDouble(a.get(2))==Double.parseDouble(b.get(2)))throw invalid();
            }
            default -> throw invalid();
        }
        return new RedisMemberChange(type,locator,a.get(2),b.get(2));
    }

    private static List<String> tuple(String raw){
        try {
            var node=Codec.JSON.reader().with(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .readTree(raw);
            if(!node.isArray() || node.size()!=3)throw invalid();
            var parts=new java.util.ArrayList<String>();
            for(var item:node){
                if(!item.isTextual() || !java.nio.charset.StandardCharsets.UTF_8.newEncoder().canEncode(item.textValue()))
                    throw invalid();
                parts.add(item.textValue());
            }
            return parts;
        } catch(java.io.IOException failure){throw invalid();}
    }

    private static final String CHECK="""
        local k,t,p,old=KEYS[1],ARGV[1],ARGV[2],ARGV[3]
        if redis.call('TYPE',k).ok ~= t then return -2 end
        local expiry=redis.call('PEXPIRETIME',k)
        if t=='hash' then
          if redis.call('HGET',k,p)~=old then return -2 end
        elseif t=='list' then
          if redis.call('LINDEX',k,p)~=old or redis.call('MEMORY','USAGE',k)>262144 then return -2 end
          local data=redis.call('DUMP',k)
          if #data>262144 then return -2 end
          expiry=string.format('%.0f',expiry)..':'..redis.sha1hex(data)
        elseif t=='set' then
          if tostring(redis.call('SISMEMBER',k,p))~=old then return -2 end
          if old=='1' and redis.call('SCARD',k)<=1 then return -2 end
        elseif t=='zset' then
          if tonumber(redis.call('ZSCORE',k,p))~=tonumber(old) then return -2 end
        else return -2 end
        """;
    private static final String APPLY=CHECK+"""
        if (t=='list' and expiry~=ARGV[5]) or (t~='list' and expiry~=tonumber(ARGV[5])) then return -2 end
        if t=='hash' then redis.call('HSET',k,p,ARGV[4])
        elseif t=='list' then redis.call('LSET',k,p,ARGV[4])
        elseif t=='set' then
          if old=='1' then redis.call('SREM',k,p) else redis.call('SADD',k,p) end
        elseif t=='zset' then redis.call('ZADD',k,'XX',ARGV[4],p) end
        return 1
        """;
    Object capture(Jedis db,String key){
        return db.eval(CHECK+"return expiry",List.of(key),List.of(type,locator,before));
    }
    boolean apply(Jedis db,String key,String expiry){
        return Long.valueOf(1).equals(db.eval(APPLY,List.of(key),List.of(type,locator,before,after,expiry)));
    }
}
