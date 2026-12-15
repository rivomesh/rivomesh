package io.github.rivomesh.cdc;

import io.github.rivomesh.api.ConnectorProvider;

import java.util.List;

public final class EmqxTargetProvider implements ConnectorProvider {
    @Override public Profile profile() {
        return new Profile("EMQX", "EMQX (MQTT)", "MQTT5_QOS1_V1", null,
                List.of(new Option("topic", "Topic", "主题", true, null, true)));
    }

    @Override public void validateConnection(String endpoint, String username, String credential) {
        EmqxMessagePublisher.validateConnection(endpoint, username, credential);
    }

    @Override public void validate(Settings settings) {
        validateConnection(settings.endpoint(), settings.username(), settings.credential());
        EmqxMessagePublisher.validateTopic(settings.options().get("topic"));
    }

    @Override public String destinationKey(Settings settings) {
        return destinationAddressKey(settings.endpoint()) + "\0" + settings.options().get("topic");
    }

    @Override public String destinationAddressKey(String endpoint) { return EmqxMessagePublisher.address(endpoint); }

    @Override public void probe(Settings settings) throws Exception {
        EmqxMessagePublisher.probe(settings.endpoint(), settings.username(), settings.credential(),
                settings.connectTimeoutMillis(), settings.options().get("tlsTrustCertsFilePath"));
    }

    @Override public ConfirmedPublisher open(Settings settings, String binding) throws Exception {
        return new EmqxMessagePublisher(settings.endpoint(), settings.username(), settings.credential(),
                settings.options().get("topic"), settings.connectTimeoutMillis(), settings.requestTimeoutMillis(), binding, settings.options().get("tlsTrustCertsFilePath"));
    }
}
