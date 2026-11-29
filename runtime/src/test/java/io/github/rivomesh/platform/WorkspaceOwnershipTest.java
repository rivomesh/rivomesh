package io.github.rivomesh.platform;

import io.github.rivomesh.Model;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class WorkspaceOwnershipTest {
    private static final String DIRECTORY = "3430fca3-c70f-4790-98c0-1fd3601bbf15";

    @Test
    void boundsHistoryAndKeepsUntrackedPredecessorsExplicit() throws Exception {
        var history = WorkspaceOwnership.initial("a", DIRECTORY);
        var oldest = history.assignments().getFirst();
        for (int index = 1; index < WorkspaceOwnership.MAX_ASSIGNMENTS; index++) {
            history = WorkspaceOwnership.move(history, false, "b", DIRECTORY);
        }
        assertFalse(history.earlierAssignmentsOmitted());
        assertEquals(oldest, history.assignments().getFirst());

        var replacement = WorkspaceOwnership.move(history, true, "c", DIRECTORY);
        assertFalse(replacement.earlierAssignmentsOmitted());
        assertEquals(WorkspaceOwnership.MAX_ASSIGNMENTS, replacement.assignments().size());
        assertFalse(replacement.assignments().contains(history.assignments().getLast()));

        var truncated = WorkspaceOwnership.move(replacement, false, "d", DIRECTORY);
        assertTrue(truncated.earlierAssignmentsOmitted());
        assertEquals(WorkspaceOwnership.MAX_ASSIGNMENTS, truncated.assignments().size());
        assertFalse(truncated.assignments().contains(oldest));
        assertEquals(truncated, Model.JSON.readValue(Model.JSON.writeValueAsBytes(truncated), WorkspaceOwnership.class));

        var legacy = WorkspaceOwnership.move(null, false, "old", DIRECTORY);
        assertTrue(legacy.earlierAssignmentsOmitted());
        assertEquals(1, legacy.assignments().size());
        assertNull(WorkspaceOwnership.initial("a", null));
        assertNull(WorkspaceOwnership.move(history, false, "b", null));
    }

    @Test
    void readsLegacyOwnerWithoutHistoryAndRefusesMismatchedOrRepeatedAssignments() throws Exception {
        String legacy = "{\"taskId\":\"orders\",\"nodeId\":\"a\",\"directoryId\":\"" + DIRECTORY + "\"}";
        var owner = Model.JSON.readValue(legacy, RatisNodeDirectory.TaskOwner.class);
        assertNull(owner.workspaceOwnership());
        assertEquals(legacy, Model.JSON.writeValueAsString(owner));

        var assignment = new WorkspaceOwnership.Assignment(UUID.randomUUID(), "b", DIRECTORY);
        assertThrows(IllegalArgumentException.class, () -> new WorkspaceOwnership(false, List.of(assignment, assignment)));
        var history = new WorkspaceOwnership(false, List.of(assignment));
        assertThrows(IllegalArgumentException.class, () -> owner.withWorkspaceOwnership(history));
    }
}
