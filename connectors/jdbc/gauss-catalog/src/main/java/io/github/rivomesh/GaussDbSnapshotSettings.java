package io.github.rivomesh;

import io.github.rivomesh.api.NativeSnapshotProvider.JdbcAccess;

public record GaussDbSnapshotSettings(Login login, boolean snapshotOnly, JdbcAccess jdbc) {
    public record Login(String url, String database, String username, String password, String clusterId,
                        String topology, String expectedVersion, boolean noOtherNodes, boolean hasPublicationOptions) {
        @Override public String toString() { return "GaussDB login"; }
    }

    @Override public String toString() { return "GaussDB snapshot settings"; }
}
