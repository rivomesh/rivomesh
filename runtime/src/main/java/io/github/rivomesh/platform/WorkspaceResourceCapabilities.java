package io.github.rivomesh.platform;

import io.github.rivomesh.api.DataWorkspaceProvider.ReadSurface;
import io.github.rivomesh.cdc.NativeSnapshots;
import java.util.Collection;
import java.util.Map;

/** Resource-scoped hints only. Never use a directory response to authorize an operation. */
record WorkspaceResourceCapabilities(boolean query, boolean change, boolean submit, boolean approve,
                                     boolean direct, boolean metrics, boolean exportReturnedRows,
                                     boolean recovery) {
    static WorkspaceResourceCapabilities read(String product, Map<String,Object> nativeRead) {
        boolean metrics = nativeRead != null && (nativeRead.get("readSurfaces") instanceof Collection<?> surfaces
                && surfaces.contains(ReadSurface.INSTANCE_METRICS_V1)
                || Boolean.TRUE.equals(nativeRead.get("groupProgress"))
                || NativeSnapshots.supports(product) && NativeSnapshots.require(product).workspaceMetrics());
        return new WorkspaceResourceCapabilities(true,false,false,false,false,metrics,true,false);
    }

    static WorkspaceResourceCapabilities write(boolean available, Collection<String> actions) {
        boolean submit = available && actions.contains("WORKSPACE_WRITE_SUBMIT");
        boolean direct = available && actions.contains("WORKSPACE_WRITE_DIRECT");
        return new WorkspaceResourceCapabilities(false,submit || direct,submit,
                available && actions.contains("WORKSPACE_WRITE_APPROVE"),direct,false,false,false);
    }
}
