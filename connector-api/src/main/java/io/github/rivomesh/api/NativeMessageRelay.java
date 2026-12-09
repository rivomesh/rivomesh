package io.github.rivomesh.api;

import io.github.rivomesh.cdc.PublicationStore;
import io.github.rivomesh.cdc.SinkAdapter;

import java.util.function.Supplier;

/** Preserves the original broker record when relaying between compatible message profiles. */
public interface NativeMessageRelay {
    void probeRelay(MessageSourceProvider.Settings source, ConnectorProvider.Settings target) throws Exception;

    SinkAdapter openRelay(MessageSourceProvider.Settings source, ConnectorProvider.Settings target,
                          PublicationStore store, Supplier<? extends RuntimeException> leaseLost) throws Exception;
}
