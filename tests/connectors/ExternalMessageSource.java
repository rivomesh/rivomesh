package io.github.rivomesh.fixture.message;

import io.github.rivomesh.api.ConnectorProvider.Option;
import io.github.rivomesh.api.MessageSourceProvider;
import io.github.rivomesh.api.TaskScope;
import io.github.rivomesh.cdc.RedisStreamsSourceProvider;
import io.github.rivomesh.cdc.SourceAdapter;

import java.util.List;
import java.util.Map;

/** Independently registers a Redis Streams profile with its own product and wire options. */
public class ExternalMessageSource implements MessageSourceProvider {
    private final RedisStreamsSourceProvider redis = new RedisStreamsSourceProvider();

    @Override public String product() { return "FIXTURE_REDIS_MESSAGE"; }

    @Override public Profile profile() {
        return new Profile("Fixture Event Channel", "fixture-event-channel-v1", "redis",
                "META-INF/rivomesh/event-channel/logo.png", List.of(
                new Option("eventChannel", "Event channel", "事件通道", true, null, true),
                new Option("consumerGroup", "Consumer group", "消费组", true, null, true),
                new Option("startPolicy", "Start policy", "起点策略", false, "EARLIEST", true)));
    }

    @Override public void validateLogin(Login login) { redis.validateLogin(login); }
    @Override public void validate(Settings settings) { redis.validate(redisSettings(settings)); }
    @Override public void validateTask(Settings settings, TaskScope.Source scope) {
        redis.validateTask(redisSettings(settings), scope);
    }
    @Override public void probe(Login login) throws Exception { redis.probe(login); }
    @Override public String probeStatus(Login login) { return redis.probeStatus(login); }
    @Override public boolean validResourceName(String name) { return redis.validResourceName(name); }
    @Override public List<String> resources(Login login) { return redis.resources(login); }
    @Override public List<String> browse(Login login, ResourcePage page) { return redis.browse(login, page); }
    @Override public SourceAdapter open(Settings settings, String pipelineId, String generation) {
        return redis.open(redisSettings(settings), pipelineId, generation);
    }

    private static Settings redisSettings(Settings settings) {
        var options = settings.options();
        return new Settings(settings.login(), settings.sourceId(), Map.of("stream", options.get("eventChannel"),
                "groupId", options.get("consumerGroup"), "start", options.get("startPolicy")));
    }

    public static final class Replacement extends ExternalMessageSource {}
}
