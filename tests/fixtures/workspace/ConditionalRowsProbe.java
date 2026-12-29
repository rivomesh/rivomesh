package io.github.rivomesh.cdc;

import redis.clients.jedis.Jedis;

public class ConditionalRowsProbe {
    private static void check(boolean value) { if (!value) throw new AssertionError(); }

    public static void main(String[] args) throws Exception {
        try (var redis = new Jedis("127.0.0.1", Integer.parseInt(args[0]))) {
            String key = "conditional";
            redis.psetex(key,30000,"a");
            long expiry = redis.pexpireTime(key);
            check(RedisWorkspaceChange.replace(redis,key,"a",expiry,"b"));
            check(redis.pexpireTime(key)==expiry && "b".equals(redis.get(key)));
            check(!RedisWorkspaceChange.replace(redis,key,"a",expiry,"c"));
            redis.pexpireAt(key,expiry+10000);
            check(!RedisWorkspaceChange.replace(redis,key,"b",expiry,"c"));
            redis.pexpireAt(key,1);
            check(!RedisWorkspaceChange.replace(redis,key,"b",expiry,"c") && !redis.exists(key));
            redis.rpush(key,"a");
            check(!RedisWorkspaceChange.replace(redis,key,"a",-1,"b"));
        }
        String url = "mongodb://127.0.0.1:"+args[1]+"/grid?directConnection=true&retryWrites=false";
        try (var mongo = MongoConnections.open(url,"editor",System.getenv("GRID_EDITOR"),4000)) {
            var db = mongo.getDatabase("grid");
            check(MongoWorkspaceChange.replace(db,"editable",1,1L,"value","new"));
            check(!MongoWorkspaceChange.replace(db,"editable",1,1L,"value","stale"));
            check(!MongoWorkspaceChange.replace(db,"editable",2,1L,"value","bad-type"));
            check(!MongoWorkspaceChange.replace(db,"editable",3,1L,"value","absent"));
            var row = db.getCollection("editable").find(new org.bson.Document("_id",1)).first();
            check(row!=null && row.getLong("version")==2 && "new".equals(row.getString("value")));
            try {
                MongoWorkspaceChange.replace(db,"visible",1,1L,"value","denied");
                throw new AssertionError("collection restriction");
            } catch (com.mongodb.MongoException denied) { check(denied.getCode()==13); }
        }
        System.out.println("PASS conditional Redis value, type and absolute TTL, MongoDB version, scalar type, no upsert and ACL");
    }
}
