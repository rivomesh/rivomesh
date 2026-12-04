package io.github.rivomesh.cdc;

import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.NativeSnapshotProvider.SourceSettings;
import io.github.rivomesh.api.SourcePosition;

import java.util.List;
import java.util.Map;

/** Shared positions and scope handling for full reads without a transaction stream. */
public abstract class CatalogSnapshotAdapter implements SourceAdapter {
    protected final SourceSettings settings;
    private final String product;
    protected SourcePosition baseline;

    protected CatalogSnapshotAdapter(String product, SourceSettings settings) {
        this.product = product;
        this.settings = settings;
    }

    protected abstract String identity() throws Exception;

    @Override
    public final String type() {
        return product;
    }

    protected final SourcePosition position(String identity) {
        return new SourcePosition(ConnectorProtocol.SOURCE_POSITION.version(), type(), settings.clusterId(),
                Map.of("identity", Codec.sha256(identity), "mode", "snapshot"));
    }

    @Override
    public final SourcePosition position() throws Exception {
        return position(identity());
    }

    @Override
    public final boolean covers(SourcePosition captured, SourcePosition required) {
        return baseline.equals(captured) && baseline.equals(required);
    }

    @Override
    public final void validateFailover(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        var observed = position();
        if (!baseline.equals(observed) || captured != null && !observed.equals(captured)
                || dependencies.stream().anyMatch(position -> !observed.equals(position)))
            throw new IllegalStateException("CATALOG_SOURCE_IDENTITY_CHANGED");
    }

    @Override
    public final void checkTopology(SourcePosition captured, List<SourcePosition> dependencies) throws Exception {
        validateFailover(captured, dependencies);
    }

    @Override
    public final Stream stream(SourcePosition captured, Receiver receiver) {
        throw new UnsupportedOperationException("CATALOG_SOURCE_SNAPSHOT_ONLY");
    }

    @Override
    public final boolean includes(SourcePosition position, String transactionId) {
        return false;
    }
}
