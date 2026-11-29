package io.github.rivomesh.api;

import java.util.List;

/**
 * Declares the evidence for a product role. Task grants and current endpoint readiness are
 * evaluated by the runtime when executing an operation.
 */
public record ConnectorCapability(String product, Role role, Status status, String evidence,
                                  List<Profile> profiles) {
    public enum Role { SOURCE, SINK, JOURNAL }
    public enum Status { AVAILABLE, VERIFIED, PARTIALLY_VERIFIED, EXPERIMENTAL, PLANNED }
    public enum Mode { SNAPSHOT, INCREMENTAL, LOG_STORAGE }

    public ConnectorCapability {
        profiles = List.copyOf(profiles);
    }

    /** A named, evidenced combination. Different topologies on the same version are separate profiles. */
    public record Profile(String version, String topology, List<Mode> modes) {
        public Profile {
            modes = List.copyOf(modes);
        }
    }
}
