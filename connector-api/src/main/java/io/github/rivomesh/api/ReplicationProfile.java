package io.github.rivomesh.api;

import java.util.List;
import java.util.Set;

/** A single route, never a union across mechanisms. Does not grant access or select a runtime driver. */
public record ReplicationProfile(
        Set<ReplicationCapability> capabilities,
        CaptureMechanism mechanism,
        Set<ChangeOperation> operations,
        Set<CaptureRequirement> requirements,
        VerificationStatus verification, String routeId, Handoff handoff) {
    public ReplicationProfile(Set<ReplicationCapability> capabilities, CaptureMechanism mechanism,
                              Set<ChangeOperation> operations, Set<CaptureRequirement> requirements,
                              VerificationStatus verification) {
        this(capabilities, mechanism, operations, requirements, verification, null, null);
    }

    /** Stable within the product and role. Never derived from list order or verification state. */
    public interface BoundCapture {
        String captureRouteId();
        void validateCheckpoint(SourcePosition position);
    }

    public enum ReplicationCapability {
        SNAPSHOT, INCREMENTAL, SNAPSHOT_AND_INCREMENTAL, TARGET_APPLY, SNAPSHOT_APPLY, INCREMENTAL_APPLY, STREAM_CONSUME, STREAM_PUBLISH
    }
    public enum CaptureMechanism {
        TRANSACTION_LOG, LOGICAL_REPLICATION, DATABASE_CDC, CHANGE_STREAM, TRANSACTIONAL_OUTBOX,
        TRIGGER, WAL_REPLICATION, APPEND_FEED, FILE_DISCOVERY, MESSAGE_STREAM
    }
    public enum ChangeOperation { INSERT, UPDATE, DELETE, TRUNCATE, DDL }
    public enum CaptureRequirement {
        PRIMARY_KEY, BUSINESS_COOPERATION, REPLICATION_PRIVILEGE, SUPPLEMENTAL_LOGGING, DEDICATED_SLOT,
        QUIESCED_SNAPSHOT, SINGLE_TABLE, FULL_ROW_IMAGE, SINGLE_REGION, REPLICA_SET
    }
    public enum VerificationStatus { UNVERIFIED, SIMULATED, EXPERIMENTAL, PARTIALLY_VERIFIED, VERIFIED }

    public ReplicationProfile {
        capabilities = Set.copyOf(capabilities);
        operations = Set.copyOf(operations);
        requirements = Set.copyOf(requirements);
        if (capabilities.isEmpty() || verification == null) throw new IllegalArgumentException("EMPTY_REPLICATION_PROFILE");
        if (routeId == null) routeId = mechanism != null ? mechanism.name()
                : capabilities.contains(ReplicationCapability.STREAM_PUBLISH) ? "STREAM_PUBLISH"
                : capabilities.contains(ReplicationCapability.TARGET_APPLY) ? "TARGET_APPLY" : "SNAPSHOT";
        if (!routeId.matches("[A-Z][A-Z0-9_]{0,63}")) throw new IllegalArgumentException("INVALID_ROUTE_ID");
        boolean combined = capabilities.contains(ReplicationCapability.SNAPSHOT_AND_INCREMENTAL);
        if (handoff == null) handoff = !combined ? Handoff.NOT_APPLICABLE
                : requirements.contains(CaptureRequirement.QUIESCED_SNAPSHOT) ? Handoff.QUIESCED : Handoff.PROVIDER_MANAGED;
        if (combined == (handoff == Handoff.NOT_APPLICABLE)
                || requirements.contains(CaptureRequirement.QUIESCED_SNAPSHOT) && handoff != Handoff.QUIESCED)
            throw new IllegalArgumentException("INVALID_SNAPSHOT_HANDOFF");
        boolean incremental = capabilities.contains(ReplicationCapability.INCREMENTAL);
        boolean stream = capabilities.contains(ReplicationCapability.STREAM_CONSUME);
        boolean target = capabilities.contains(ReplicationCapability.TARGET_APPLY);
        boolean applyChanges = capabilities.contains(ReplicationCapability.INCREMENTAL_APPLY);
        if ((applyChanges || capabilities.contains(ReplicationCapability.SNAPSHOT_APPLY)) && !target
                || applyChanges && operations.isEmpty()
                || target && (incremental || stream || capabilities.contains(ReplicationCapability.SNAPSHOT))
                || capabilities.contains(ReplicationCapability.STREAM_PUBLISH) && capabilities.size() != 1
                || stream && capabilities.size() != 1
                || combined && !(incremental && capabilities.contains(ReplicationCapability.SNAPSHOT))
                || (incremental || stream) != (mechanism != null)
                || stream != (mechanism == CaptureMechanism.MESSAGE_STREAM)
                || !operations.isEmpty() && !(incremental || capabilities.contains(ReplicationCapability.TARGET_APPLY)))
            throw new IllegalArgumentException("INVALID_REPLICATION_ROUTE");
    }

    public enum Handoff { NOT_APPLICABLE, ONLINE, QUIESCED, TABLE_READ_LOCK, PROVIDER_MANAGED }

    /** Necessary row-level checks only. Format, key and runtime preflight remain mandatory. */
    public boolean supportsTransferTo(ReplicationProfile sink, boolean snapshot, Set<ChangeOperation> requested) {
        if (!snapshot && requested.isEmpty()) return false;
        if (snapshot && (!capabilities.contains(ReplicationCapability.SNAPSHOT)
                || !sink.capabilities.contains(ReplicationCapability.SNAPSHOT_APPLY))) return false;
        if (requested.isEmpty()) return true;
        return capabilities.contains(ReplicationCapability.INCREMENTAL)
                && (!snapshot || capabilities.contains(ReplicationCapability.SNAPSHOT_AND_INCREMENTAL))
                && sink.capabilities.contains(ReplicationCapability.INCREMENTAL_APPLY)
                && operations.containsAll(requested) && sink.operations.containsAll(requested);
    }

    /** A constrained target rejects out-of-contract changes before applying them.
     * The engine must never silently filter non-matching events. */
    public interface GuardedTarget {
        Set<ChangeOperation> requiredSourceOperations();
    }

    /** Optional role override. An empty contribution inherits built-in routes, if present.
     * A non-empty list replaces the entire role. Neither case grants runtime access. */
    public interface Provider {
        List<ReplicationProfile> replicationProfiles(String product, ConnectorCapability.Role role);
    }

    /** Row delivery only. DDL and TRUNCATE must stop or use a separate approval path. */
    public interface RowChangeTarget extends GuardedTarget {
        @Override default Set<ChangeOperation> requiredSourceOperations() {
            return Set.of(ChangeOperation.INSERT,ChangeOperation.UPDATE,ChangeOperation.DELETE);
        }
    }

    /** Full-image keyed replication. */
    public interface KeyedTarget extends RowChangeTarget {}
}
