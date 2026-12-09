package io.github.rivomesh.cdc;

import io.github.rivomesh.api.ConnectorProvider;
import io.github.rivomesh.transport.ibmmq.IbmMqAddress;

import java.util.List;
import java.util.Set;

public final class IbmMqTargetProvider implements ConnectorProvider {
    @Override public Profile profile() {
        return new Profile("IBM_MQ", "IBM MQ", "MQI_SYNCPOINT_V1", null,
                List.of(new Option("queue", "Queue", "队列", true, null, true)));
    }

    @Override public void validateConnection(String endpoint, String username, String credential) {
        IbmMqAddress.validateLogin(endpoint, username, credential);
    }

    @Override public void validate(Settings settings) {
        validateConnection(settings.endpoint(), settings.username(), settings.credential());
        IbmMqAddress.validateQueue(settings.options().get("queue"));
    }

    @Override public String destinationKey(Settings settings) {
        return destinationAddressKey(settings.endpoint()) + "\0" + settings.options().get("queue");
    }

    @Override public String destinationAddressKey(String endpoint) { return IbmMqAddress.parse(endpoint).queueScope(); }

    @Override public void probe(Settings settings) throws Exception {
        if (!settings.options().containsKey("queue")) {
            IbmMqMessagePublisher.probe(settings.endpoint(), settings.username(), settings.credential());
            return;
        }
        try (var publisher = open(settings, null)) {
            publisher.require(Set.of());
        }
    }

    @Override public ConfirmedPublisher open(Settings settings, String binding) throws Exception {
        return new IbmMqMessagePublisher(settings.endpoint(), settings.username(), settings.credential(),
                settings.options().get("queue"),
                Integer.parseInt(settings.options().getOrDefault("maxMessageBytes", "1048576")));
    }
}
