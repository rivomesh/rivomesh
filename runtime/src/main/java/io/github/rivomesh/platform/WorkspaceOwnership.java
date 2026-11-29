package io.github.rivomesh.platform;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.UUID;
import java.util.regex.Pattern;

/** Retained placement order for task telemetry. The tail of a pending placement is a reservation only. */
record WorkspaceOwnership(boolean earlierAssignmentsOmitted, List<WorkspaceOwnership.Assignment> assignments) {
    static final int MAX_ASSIGNMENTS = 8;
    private static final Pattern NODE = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._-]{0,63}");
    private static final Pattern DIRECTORY = Pattern.compile("[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}");

    record Assignment(UUID id, String nodeId, String directoryId) {
        Assignment {
            if (id == null || id.version() != 4 || !hasIdentity(nodeId, directoryId)) {
                throw new IllegalArgumentException("WORKSPACE_OWNERSHIP_INVALID");
            }
        }

        boolean matches(String node, String directory) {
            return nodeId.equals(node) && directoryId.equals(directory);
        }
    }

    WorkspaceOwnership {
        if (assignments == null || assignments.isEmpty() || assignments.size() > MAX_ASSIGNMENTS) {
            throw new IllegalArgumentException("WORKSPACE_OWNERSHIP_INVALID");
        }
        var ids = new HashSet<UUID>();
        for (var assignment : assignments) {
            if (assignment == null || !ids.add(assignment.id())) {
                throw new IllegalArgumentException("WORKSPACE_OWNERSHIP_INVALID");
            }
        }
        assignments = List.copyOf(assignments);
    }

    private static boolean hasIdentity(String node, String directory) {
        return node != null && NODE.matcher(node).matches() && directory != null && DIRECTORY.matcher(directory).matches();
    }

    static WorkspaceOwnership initial(String node, String directory) {
        return hasIdentity(node, directory)
                ? new WorkspaceOwnership(false, List.of(new Assignment(UUID.randomUUID(), node, directory))) : null;
    }

    static WorkspaceOwnership move(WorkspaceOwnership previous, boolean replacePendingAssignment,
                                   String node, String directory) {
        if (!hasIdentity(node, directory)) return null;
        var next = new ArrayList<Assignment>();
        boolean omitted = previous == null || previous.earlierAssignmentsOmitted();
        if (previous != null) {
            next.addAll(previous.assignments());
            if (replacePendingAssignment) next.removeLast();
            else if (next.size() == MAX_ASSIGNMENTS) {
                next.removeFirst();
                omitted = true;
            }
        }
        next.add(new Assignment(UUID.randomUUID(), node, directory));
        return new WorkspaceOwnership(omitted, next);
    }
}
