package io.github.rivomesh.platform;

import io.github.rivomesh.api.WorkspaceExtension;
import io.github.rivomesh.platform.WorkspaceExtensions.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;

import static io.github.rivomesh.api.WorkspaceExtension.Action.*;
import static org.junit.jupiter.api.Assertions.*;

public class WorkspaceExtensionsTest {
    public static class Fixture implements WorkspaceExtension.Planner {
        public Descriptor descriptor() {
            return new Descriptor("new-db", "change.plan", 1, View.TABLE, Set.of(UPDATE), 10);
        }
        public Statement compile(Origin origin, Change change) { throw new AssertionError(); }
    }
    public static class Replacement extends Fixture {}
    private static final Key KEY = new Key("new-db", "change.plan");
    private static final Set<WorkspaceExtension.Action> YES = Set.of(UPDATE);
    private static final Scope ALL = new Scope(YES, YES, YES, YES, YES, YES, YES);

    @Test void requiresEveryGrantOnEveryCall() {
        var index = WorkspaceExtensions.index(List.of(new Fixture()));
        assertTrue(index.decide(KEY, 1, UPDATE, ALL).allowed());
        assertEquals(Denial.VERSION, index.decide(KEY, 2, UPDATE, ALL).denial());
        assertEquals(Denial.UNDECLARED, index.decide(KEY, 1, DELETE, ALL).denial());
        var read = Set.of(QUERY);
        assertEquals(Denial.TENANT, index.decide(KEY, 1, UPDATE,
                new Scope(YES, read, YES, YES, YES, YES, YES)).denial());
        assertEquals(Denial.IDENTITY, index.decide(KEY, 1, UPDATE,
                new Scope(YES, YES, YES, YES, read, YES, YES)).denial());
        assertEquals(Denial.RESOURCE, index.decide(KEY, 1, UPDATE,
                new Scope(YES, YES, YES, read, YES, YES, YES)).denial());
    }

    private record Browse(String product, String capability, WorkspaceExtension.View view, boolean installed)
            implements WorkspaceExtension.Browser {
        public Descriptor descriptor() { return new Descriptor(product, capability, 1, view, Set.of(BROWSE), 32); }
        public io.github.rivomesh.api.DataWorkspaceProvider.Preview browse(
                io.github.rivomesh.api.NativeSnapshotProvider.Login login, String handle, int limit) {
            throw new AssertionError("Capability lookup must not read data");
        }
    }

    @Test void viewsDoNotConferAuthority() {
        var permissions = Set.of(BROWSE, UPDATE, PUBLISH, OPERATE);
        var scope = new Scope(permissions, permissions, permissions, permissions, permissions, permissions, permissions);
        for (var pair : List.of(List.of("key-value", "stream"), List.of("search", "document"),
                List.of("sql", "analysis"))) {
            var index = WorkspaceExtensions.index(List.of(
                    new Browse("fixture", pair.getFirst(), WorkspaceExtension.View.TABLE, true),
                    new Browse("fixture", pair.getLast(), WorkspaceExtension.View.JSON, false)));
            var available = index.available("fixture", scope);
            assertEquals(2, available.size());
            assertEquals(1, available.stream().filter(v -> v.actions().getFirst().allowed()).count());
            var key = new Key("fixture", pair.getFirst());
            for (var action : List.of(PUBLISH, OPERATE, UPDATE)) {
                assertEquals(Denial.UNDECLARED, index.decide(key, 1, action, scope).denial());
            }
            assertEquals(Denial.NODE, index.decide(key, 1, BROWSE, new Scope(Set.of(), permissions,
                    permissions, permissions, permissions, permissions, permissions)).denial());
        }
    }

    @Test void invalidDeclarationsNeverEnableActions() {
        WorkspaceExtension description = () -> new Fixture().descriptor();
        var missing = new Fixture() { public boolean installed() { throw new NoClassDefFoundError(); } };
        var incompatible = new Fixture() {
            public Descriptor descriptor() { return new Descriptor("new-db", "change.plan", 2, View.TABLE, YES, 1); }
        };
        for (List<WorkspaceExtension> providers : List.<List<WorkspaceExtension>>of(List.of(description),
                List.of(missing), List.of(incompatible), List.of(new Fixture(), new Replacement()))) {
            var index = WorkspaceExtensions.index(providers);
            assertFalse(index.errors().isEmpty());
            assertFalse(index.decide(KEY, 1, UPDATE, ALL).allowed());
        }
    }

    @Test void discoveryUsesFreshSnapshot(@TempDir Path directory) throws Exception {
        var service = directory.resolve("META-INF/services/" + WorkspaceExtension.class.getName());
        Files.createDirectories(service.getParent());
        for (var provider : List.of(Fixture.class.getName(), Replacement.class.getName(), "")) {
            Files.writeString(service, "missing.Provider\n" + provider);
            try (var loader = new URLClassLoader(new java.net.URL[]{directory.toUri().toURL()}, getClass().getClassLoader())) {
                var index = WorkspaceExtensions.discover(loader);
                assertFalse(index.errors().isEmpty());
                assertEquals(!provider.isEmpty(), index.decide(KEY, 1, UPDATE, ALL).allowed());
                if (!provider.isEmpty()) assertEquals(provider, index.inventory().stream()
                        .filter(e -> e.descriptor().product().equals(KEY.product())).findFirst().orElseThrow().source());
            }
        }
    }
}
