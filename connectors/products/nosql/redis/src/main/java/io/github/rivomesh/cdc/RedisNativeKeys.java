package io.github.rivomesh.cdc;

import java.nio.charset.StandardCharsets;
import java.util.*;
import redis.clients.jedis.Jedis;

/** Binary namespace and staged RESTORE share the receipt's Lua fence. */
final class RedisNativeKeys {
    // Prevalidate and stage each replacement before publishing any business key.
    // Temporary keys have independent random names and always expire.
    static final String STAGE="""
            if #ARGV>#KEYS*4 then
            local staged={}
            local clock=redis.call('TIME')
            local now=tonumber(clock[1])*1000+math.floor(tonumber(clock[2])/1000)
            local j=#KEYS*4+1
            while j<=#ARGV do
                local k,tmp,method,expire,count=ARGV[j],ARGV[j+1],ARGV[j+2],ARGV[j+3],tonumber(ARGV[j+4])
                local ttl=tonumber(expire)
                if not redis.acl_check_cmd('DEL',k) or not redis.acl_check_cmd('PEXPIRE',tmp,30000)
                    or not redis.acl_check_cmd('PERSIST',tmp) or not redis.acl_check_cmd('RENAME',tmp,k)
                    or not redis.acl_check_cmd('PEXPIREAT',tmp,expire) then
                    return redis.error_reply('REDIS_TARGET_PERMISSION_DENIED')
                end
                if method=='delete' or (ttl>=0 and ttl<=now) then
                    staged[#staged+1]={k}
                else
                    if redis.call('EXISTS',tmp)~=0 then return 0 end
                    if method=='dump' then
                        redis.call('RESTORE',tmp,30000,ARGV[j+5])
                    elseif method=='hash' then
                        redis.call('HSET',tmp,unpack(ARGV,j+5,j+4+count))
                        redis.call('PEXPIRE',tmp,30000)
                    else
                        redis.call('SET',tmp,ARGV[j+5],'PX',30000)
                    end
                    staged[#staged+1]={k,tmp,expire}
                end
                j=j+5+count
            end
            for _,entry in ipairs(staged) do
                if entry[2] then
                    redis.call('RENAME',entry[2],entry[1])
                    if entry[3]=='-1' then redis.call('PERSIST',entry[1])
                    else redis.call('PEXPIREAT',entry[1],entry[3]) end
                else redis.call('DEL',entry[1]) end
            end
            end
            """;

    private record Entry(String method,String expire,List<byte[]> data) {}
    private final Map<String,Entry> entries=new LinkedHashMap<>();
    static boolean supports(TableSchema table) {
        return "REDIS".equals(table.sourceEngine) && table.primaryKey.equals(List.of("redis_key"));
    }

    long change(TableSchema table,List<Cell> row,boolean delete) {
        if(row.size()!=3 || row.stream().anyMatch(c->!c.present)) throw invalid();
        var decoder=Base64.getDecoder();
        var key=row.getFirst().value;
        if(decoder.decode(key).length>512 || entries.size()>=2046) throw invalid();
        if(delete) { entries.put(key,new Entry("delete","-1",List.of()));return key.length(); }
        var ttl=row.get(2).value;
        long expire=ttl==null?-1:Long.parseLong(ttl);
        if(expire< -1 || expire>9007199254740991L)throw invalid();
        var data=decoder.decode(row.get(1).value);
        if(data.length>262144) throw invalid();
        String method="DUMP".equals(table.properties.get("redis.encoding"))?"dump":"string";
        if(method.equals("dump"))validateDump(data);
        var parts=new ArrayList<byte[]>();
        if(table.name.equals("redis_hashes")){
            method="hash";
            try {
                var fields=Codec.JSON.readTree(data);
                if(!fields.isObject() || fields.isEmpty() || fields.size()>1024) throw invalid();
                for(var field:fields.properties()){
                    parts.add(decoder.decode(field.getKey()));
                    parts.add(decoder.decode(field.getValue().textValue()));
                }
            } catch(java.io.IOException e){throw invalid();}
        }else parts.add(data);
        entries.put(key,new Entry(method,Long.toString(expire),parts));
        return key.length()+data.length+128L;
    }
    static void validateDump(byte[] data) {
        if(data.length<11)throw invalid();
        int type=Byte.toUnsignedInt(data[0]);
        // Redis 7.4 built-in encodings only. Never send module images to RESTORE.
        if(type>21 || (type>=6 && type<=8))throw invalid();
    }
    private static IllegalArgumentException invalid(){return new IllegalArgumentException("REDIS_TARGET_IMAGE_INVALID");}
    private static byte[] utf8(String text){return text.getBytes(StandardCharsets.UTF_8);}
    Object commit(Jedis connection,String cas,String prefix,Set<String> keys,List<String> args){
        if(entries.isEmpty())return connection.eval(cas,List.copyOf(keys),args);
        var binary=new ArrayList<byte[]>();
        args.forEach(value->binary.add(utf8(value)));
        entries.forEach((id,entry)->{
            byte[] head=utf8(prefix+"key:");
            byte[] key=Base64.getDecoder().decode(id);
            var destination=Arrays.copyOf(head,head.length+key.length);
            System.arraycopy(key,0,destination,head.length,key.length);
            binary.add(destination);
            binary.add(utf8(prefix+"stage:"+UUID.randomUUID()));
            binary.add(utf8(entry.method));
            binary.add(utf8(entry.expire));
            binary.add(utf8(Integer.toString(entry.data.size())));
            binary.addAll(entry.data);
        });
        return connection.eval(utf8(cas),keys.stream().map(RedisNativeKeys::utf8).toList(),binary);
    }
}
