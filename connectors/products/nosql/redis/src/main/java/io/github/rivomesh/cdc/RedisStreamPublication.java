package io.github.rivomesh.cdc;

import io.github.rivomesh.api.TextStreamPublication;
import io.github.rivomesh.platform.RedisStreamCatalog;
import java.time.Instant;
import java.util.List;
import redis.clients.jedis.Jedis;

/** Append one UTF-8 field to an existing stream at its reviewed last generated ID. */
public final class RedisStreamPublication extends TextStreamPublication {
    private static final String PRODUCT = RedisStreamsSourceProvider.PRODUCT;
    private static final String CHECK = """
            if redis.call('TYPE',KEYS[1]).ok ~= 'stream' then return false end
            local info = redis.call('XINFO','STREAM',KEYS[1])
            local tail = nil
            for i=1,#info,2 do
              if info[i]=='last-generated-id' then tail=info[i+1] end
            end
            """;
    private static final String APPEND = CHECK + """
            if not tail or tail~=ARGV[1] then return false end
            return redis.call('XADD',KEYS[1],'NOMKSTREAM','*',ARGV[2],ARGV[3])
            """;

    @Override protected String product() { return PRODUCT; }
    @Override protected boolean validStream(String name) { return RedisStreamCatalog.validName(name); }
    @Override protected boolean validSelector(String name) { return name.matches("[A-Za-z_][A-Za-z0-9_.-]{0,127}"); }
    @Override protected void checkPosition(String version) { RedisStreamPosition.Id.parse(version); }
    @Override protected String command(Item item) {
        return "XADD <stream> NOMKSTREAM * <field> <payload> · IF last-generated-id = "+item.version();
    }

    private Jedis connect(Binding binding) throws Exception {
        if (!binding.target().handle().equals(resourceHandle(binding.resource()))) throw invalid();
        var login=binding.login();
        return RedisMessagePublisher.connect(login.endpoint(),login.username(),login.credential(),1500,1500,binding.brokerCa());
    }

    @Override protected String position(Binding binding,String selector) throws Exception {
        try (var db=connect(binding)) {
            Object tail=db.evalReadonly(CHECK+"return tail",List.of(binding.resource()),List.of());
            if (!(tail instanceof String position)) throw invalid();
            return position;
        }
    }

    @Override public Receipt dispatch(Binding binding,Plan plan,String request,String node) throws Exception {
        validateBinding(binding,plan);
        var item=plan.items().getFirst();
        try (var db=connect(binding)) {
            if (!Instant.now().isBefore(plan.expiresAt())) throw invalid();
            Object position=db.eval(APPEND,List.of(binding.resource()),List.of(item.version(),
                    item.expected().get("value").text(),item.proposed().get("value").text()));
            Result outcome=position==null ? new Result(item.handle(),State.REJECTED,null,"REDIS_CONDITION_CHANGED")
                    : new Result(item.handle(),State.APPLIED,1L,"APPLIED");
            return new Receipt(request,plan.id(),node,(String)position,List.of(outcome),Instant.now());
        }
    }
}
