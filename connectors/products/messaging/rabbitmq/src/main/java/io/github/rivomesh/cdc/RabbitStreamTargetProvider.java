package io.github.rivomesh.cdc;

import io.github.rivomesh.api.ConnectorProvider;
import io.github.rivomesh.transport.rabbitstream.RabbitStreamIngress;

import java.util.List;
import java.util.Locale;

public final class RabbitStreamTargetProvider implements ConnectorProvider {
    @Override public Profile profile() {
        return new Profile("RABBITMQ_STREAM", "RabbitMQ Stream", "RABBITMQ_STREAM_V1", null, List.of());
    }

    @Override public void validateConnection(String endpoint, String username, String credential) {
        RabbitStreamMessagePublisher.settings(endpoint, username, credential, "rivomesh", 1048576, null);
    }

    @Override public void validate(Settings settings) {
        var profile = profile(settings);
        if (partitions(settings) != 0) RabbitStreamIngress.partitionNames(profile.stream(), partitions(settings));
    }

    @Override public String destinationKey(Settings settings) {
        return settings.endpoint() + "\0" + settings.options().get("stream");
    }

    @Override public List<String> destinationClaims(Settings settings) {
        var profile = profile(settings);
        int partitions = partitions(settings);
        var streams = partitions == 0 ? List.of(profile.stream()) : RabbitStreamIngress.partitionNames(profile.stream(), partitions);
        return profile.endpoints().stream().flatMap(endpoint -> streams.stream().map(stream ->
                endpoint.host().toLowerCase(Locale.ROOT) + ":" + endpoint.port() + "\0" + endpoint.vhost() + "\0" + stream)).toList();
    }

    @Override public void probe(Settings settings) throws Exception {
        var profile = profile(settings);
        var names = partitions(settings) == 0 ? List.of(profile.stream())
                : RabbitSuperStreamMessagePublisher.verifyTopology(profile, partitions(settings));
        for (String name : names)
            try (var wire = new RabbitStreamIngress(profile.forStream(name))) {
                wire.extent();
            }
    }

    @Override public ConfirmedPublisher open(Settings settings, String binding) throws Exception {
        var profile = profile(settings);
        int timeout = settings.requestTimeoutMillis();
        int partitions = partitions(settings);
        return partitions == 0 ? new RabbitStreamMessagePublisher(profile, binding, timeout)
                : new RabbitSuperStreamMessagePublisher(profile, partitions, binding, timeout);
    }

    private static RabbitStreamIngress.Settings profile(Settings settings) {
        var options = settings.options();
        return RabbitStreamMessagePublisher.settings(settings.endpoint(), settings.username(), settings.credential(),
                options.get("stream"), Integer.parseInt(options.getOrDefault("maxMessageBytes", "1048576")), options.get("tlsTrustCertsFilePath"));
    }

    private static int partitions(Settings settings) {
        return Integer.parseInt(settings.options().getOrDefault("superStreamPartitions", "0"));
    }
}
