package io.github.rivomesh.api;

import io.github.rivomesh.cdc.SourceAdapter;
import java.util.Map;

/** Factories belong to the installed source provider. A missing route must never imply AUTO. */
public interface CaptureProvider {
    interface DatabaseSelection {
        DatabaseSourceProvider.NativeSettings source();
        String database();
        default String endpoint() { return source().endpoint(); }
    }

    record Context(NativeSnapshotProvider.SourceSettings settings, String journalNamespace, int maxRows,
                   String database) {
        public Context(NativeSnapshotProvider.SourceSettings settings, String journalNamespace, int maxRows) {
            this(settings,journalNamespace,maxRows,null);
        }
    }

    @FunctionalInterface
    interface Factory {
        SourceAdapter open(Context context) throws Exception;
    }

    default String capturePresentationKey() { return null; }

    default Map<String,Factory> captureFactories() { return Map.of(); }

    default SourceAdapter openCapture(String route, Context context) throws Exception {
        var factory = captureFactories().get(route);
        if (factory == null) throw new IllegalArgumentException("CAPTURE_ROUTE_UNAVAILABLE");
        var source = factory.open(context);
        if (source == null) throw new IllegalStateException("CAPTURE_ROUTE_UNAVAILABLE");
        try {
            if (!(source instanceof ReplicationProfile.BoundCapture bound) || !route.equals(bound.captureRouteId()))
                throw new IllegalStateException("CAPTURE_ROUTE_CHANGED");
            return source;
        } catch (Exception failure) {
            try { source.close(); } catch (Exception close) { failure.addSuppressed(close); }
            throw failure;
        }
    }
}
