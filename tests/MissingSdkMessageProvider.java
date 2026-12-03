package io.github.rivomesh.fixture;

import io.github.rivomesh.api.ConnectorProvider;
import io.github.rivomesh.cdc.ConfirmedPublisher;
import io.github.rivomesh.example.httpreceipt.HttpReceiptProvider;

/** Reuses the fixture profile while exercising lazy linkage to an omitted SDK. */
public final class MissingSdkMessageProvider implements ConnectorProvider {
    private final HttpReceiptProvider delegate = new HttpReceiptProvider();

    public Profile profile() { return delegate.profile(); }

    public void validateConnection(String endpoint, String username, String credential) {
        delegate.validateConnection(endpoint, username, credential);
    }

    public void validate(Settings settings) { delegate.validate(settings); }

    public String destinationKey(Settings settings) { return delegate.destinationKey(settings); }

    public void probe(Settings settings) throws Exception {
        OptionalMessageSdk.require();
        delegate.probe(settings);
    }

    public ConfirmedPublisher open(Settings settings, String binding) throws Exception {
        OptionalMessageSdk.require();
        return delegate.open(settings, binding);
    }
}

final class OptionalMessageSdk {
    static void require() {}
}
