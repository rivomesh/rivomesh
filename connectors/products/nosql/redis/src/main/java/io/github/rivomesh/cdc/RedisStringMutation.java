package io.github.rivomesh.cdc;

import io.github.rivomesh.api.WorkspaceMutation;
import redis.clients.jedis.Jedis;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Set;

/** One Redis 7 string, with the key resolved by the host from the authorized handle. */
public final class RedisStringMutation implements WorkspaceMutation.KeyLifecycle {
    /** Bind a resolved key to the reviewed target without copying raw key names into receipts. */
    public static String handle(String key) {
        if (key==null || key.isEmpty() || key.length()>512 || !StandardCharsets.UTF_8.newEncoder().canEncode(key))
            throw invalid();
        try {
            byte[] digest=java.security.MessageDigest.getInstance("SHA-256").digest(key.getBytes(StandardCharsets.UTF_8));
            return "redis-string-"+java.util.HexFormat.of().formatHex(digest);
        } catch (java.security.NoSuchAlgorithmException unavailable) {
            throw new IllegalStateException(unavailable);
        }
    }

    @Override public String resourceHandle(String resource) { return handle(resource); }

    // Compare bytes on the server, so a clipped or lossy display value cannot be edited.
    private static final String CAPTURE = """
            if redis.call('TYPE',KEYS[1]).ok ~= 'string' then return -2 end
            if redis.call('STRLEN',KEYS[1]) ~= string.len(ARGV[1]) then return -2 end
            if redis.call('GET',KEYS[1]) ~= ARGV[1] then return -2 end
            return redis.call('PEXPIRETIME',KEYS[1])
            """;

    @Override public Item capture(Binding binding, String original, String replacement) throws Exception {
        Target target=binding.target();
        if (!"REDIS".equals(target.product()) || target.action()!=Action.UPDATE
                || !handle(binding.resource()).equals(target.handle())) throw invalid();
        Value before=normalize(new Value("TEXT","string","UTF-8",Presence.VALUE,original));
        Value after=normalize(new Value("TEXT","string","UTF-8",Presence.VALUE,replacement));
        var login=binding.login();
        try (var db=RedisPrimaryScan.forKey(login.endpoint(),login.username(),login.credential(),binding.resource())) {
            if (RedisKeyChange.CAPABILITY.equals(target.schemaRevision())) {
                var change=RedisKeyChange.parse(original,replacement);
                Object result=change.run(db,binding.resource(),"");
                if (!(result instanceof String version)) throw new IllegalArgumentException("REDIS_CONDITION_CHANGED");
                return new Item(target.handle(),version,java.util.Map.of("value",before),java.util.Map.of("value",after));
            }
            Object observed=RedisMemberChange.CAPABILITY.equals(target.schemaRevision())
                    ? RedisMemberChange.parse(original,replacement).capture(db,binding.resource()) : db.eval(CAPTURE,List.of(binding.resource()),List.of(original));
            if (observed instanceof String stamp && stamp.matches("(-1|[1-9][0-9]{0,15}):[0-9a-f]{40}"))
                return new Item(target.handle(),stamp,java.util.Map.of("value",before),java.util.Map.of("value",after));
            if (!(observed instanceof Long expiry) || expiry < -1 || expiry > 9007199254740991L)
                throw new IllegalArgumentException("REDIS_CONDITION_CHANGED");
            return new Item(target.handle(),Long.toString(expiry),java.util.Map.of("value",before),
                    java.util.Map.of("value",after));
        }
    }

    @Override public Descriptor descriptor() {
        return new Descriptor("REDIS","mutation.plan",1,View.TREE,Set.of(Action.UPDATE),1);
    }

    @Override public Value normalize(Value value) {
        if (value.presence()!=Presence.VALUE || !"TEXT".equals(value.logicalType())
                || !"string".equals(value.nativeType()) || !"UTF-8".equals(value.encoding())
                || value.text().length()>16384 || !StandardCharsets.UTF_8.newEncoder().canEncode(value.text()))
            throw invalid();
        return value;
    }

    private long validate(Target target, List<Item> items) {
        if (!"REDIS".equals(target.product()) || target.action()!=Action.UPDATE || items.size()!=1) throw invalid();
        var row=items.getFirst();
        if (!row.handle().matches("redis-string-[0-9a-f]{64}") || !row.handle().equals(target.handle()) || !row.expected().keySet().equals(Set.of("value"))
                || !row.proposed().keySet().equals(Set.of("value"))) throw invalid();
        normalize(row.expected().get("value"));
        normalize(row.proposed().get("value"));
        if (RedisMemberChange.CAPABILITY.equals(target.schemaRevision())) {
            var member=RedisMemberChange.parse(row.expected().get("value").text(),row.proposed().get("value").text());
            if (member.type().equals("list")) {
                if (!row.version().matches("(-1|[1-9][0-9]{0,15}):[0-9a-f]{40}")) throw invalid();
                return Long.parseLong(row.version().split(":")[0]);
            }
        }
        if (RedisKeyChange.CAPABILITY.equals(target.schemaRevision())) {
            var change=RedisKeyChange.parse(row.expected().get("value").text(),row.proposed().get("value").text());
            if (change.operation().equals("CREATE")) {
                if (!row.version().equals("-1:absent")) throw invalid();
                return -1;
            }
            if (!row.version().matches("(-1|[1-9][0-9]{0,15}):[0-9a-f]{40}")) throw invalid();
            return Long.parseLong(row.version().split(":")[0]);
        }
        // PEXPIRETIME is -1 for a persistent key. -2 means the key no longer exists.
        if (!row.version().matches("-1|[1-9][0-9]{0,15}")) throw invalid();
        long expiry=Long.parseLong(row.version());
        if (expiry>9007199254740991L) throw invalid();
        return expiry;
    }

    @Override public Decision assess(Target target,List<Item> items) {
        long expiry=validate(target,items);
        return new Decision(Set.of(Path.SUBMIT,Path.DIRECT),Set.of(),
                expiry==-1 ? Instant.MAX : Instant.ofEpochMilli(expiry));
    }

    @Override public Plan preview(String id,Target target,List<Item> items,Instant expiresAt) {
        if (expiresAt.isAfter(assess(target,items).expiresAt())) throw invalid();
        if (RedisKeyChange.CAPABILITY.equals(target.schemaRevision())) {
            var row=items.getFirst();
            var change=RedisKeyChange.parse(row.expected().get("value").text(),row.proposed().get("value").text());
            return new Plan(id,target,items,Semantics.ATOMIC,change.command()+" <key> · "+change.type()
                    +" · "+(change.operation().equals("CREATE")?"NX":"IF content and PEXPIRETIME match"),expiresAt);
        }
        if (RedisMemberChange.CAPABILITY.equals(target.schemaRevision())) {
            var row=items.getFirst();
            var member=RedisMemberChange.parse(row.expected().get("value").text(),row.proposed().get("value").text());
            return new Plan(id,target,items,Semantics.ATOMIC,
                    member.type()+" conditional member update IF type, field value and PEXPIRETIME match",expiresAt);
        }
        return new Plan(id,target,items,Semantics.ATOMIC,"SET <key> <value> XX KEEPTTL IF value and PEXPIRETIME match",expiresAt);
    }

    @Override public void validateBinding(Binding binding, Plan plan) {
        if (!binding.target().equals(plan.target()) || !handle(binding.resource()).equals(plan.target().handle()))
            throw invalid();
        RedisKeyValueWorkspace.validateEndpoint(binding.login().endpoint());
    }

    @Override public Receipt dispatch(Binding binding, Plan plan, String requestId, String node) throws Exception {
        validateBinding(binding,plan);
        var login=binding.login();
        try (var db=RedisPrimaryScan.forKey(login.endpoint(),login.username(),login.credential(),binding.resource())) {
            return execute(db,binding.resource(),binding.target(),plan,requestId,node);
        }
    }

    public Receipt execute(Jedis db,String key,Target current,Plan plan,String requestId,String executor) {
        if (!plan.equals(preview(plan.id(),current,plan.items(),plan.expiresAt()))
                || !Instant.now().isBefore(plan.expiresAt()) || !handle(key).equals(current.handle())
                || requestId==null || requestId.isBlank() || executor==null || executor.isBlank()) throw invalid();
        Item row=plan.items().getFirst();
        Result result;
        try {
            boolean applied=RedisKeyChange.CAPABILITY.equals(current.schemaRevision())
                    ? Long.valueOf(1).equals(RedisKeyChange.parse(row.expected().get("value").text(),
                            row.proposed().get("value").text()).run(db,key,row.version()))
                    : RedisMemberChange.CAPABILITY.equals(current.schemaRevision())
                    ? RedisMemberChange.parse(row.expected().get("value").text(),row.proposed().get("value").text())
                        .apply(db,key,row.version())
                    : RedisWorkspaceChange.replace(db,key,row.expected().get("value").text(),
                    validate(current,plan.items()),row.proposed().get("value").text());
            result=applied ? new Result(row.handle(),State.APPLIED,1L,"APPLIED")
                    : new Result(row.handle(),State.REJECTED,null,"REDIS_CONDITION_CHANGED");
        } catch (redis.clients.jedis.exceptions.JedisException uncertain) {
            result=new Result(row.handle(),State.UNKNOWN,null,"REDIS_OUTCOME_UNKNOWN");
        }
        return new Receipt(requestId,plan.id(),executor,null,List.of(result),Instant.now());
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("WORKSPACE_MUTATION_INVALID");
    }
}
