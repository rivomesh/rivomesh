package io.github.rivomesh.example.csv;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class MountedCsvTest {
    @TempDir Path temporary;

    @Test void rejectsSymlinksAndEscapingNames() throws Exception {
        Path parent = temporary.toRealPath();
        Path dataset = Files.createDirectory(parent.resolve("input"));
        var root = MountedCsv.child(parent, "input");
        Path outside = Files.writeString(parent.resolve("outside.csv"), "secret");
        Files.createSymbolicLink(dataset.resolve("linked.csv"), outside);
        Files.createSymbolicLink(parent.resolve("link"), dataset);
        Files.writeString(dataset.resolve("visible.csv"), "id\n1\n");
        assertEquals(List.of("visible"), MountedCsv.list(root));
        assertThrows(IllegalStateException.class, () -> MountedCsv.read(MountedCsv.file(root, "linked")));
        assertThrows(IllegalStateException.class, () -> MountedCsv.child(parent, "link"));
        assertThrows(IllegalArgumentException.class, () -> MountedCsv.file(root, "../outside"));
        assertThrows(IllegalArgumentException.class, () -> MountedCsv.dataset("csv://local/input%2F.."));
    }

    @Test void fencesReplacedDatasetAndPreservesImmutablePublication() throws Exception {
        Path parent = temporary.toRealPath();
        Path dataset = Files.createDirectory(parent.resolve("input"));
        var root = MountedCsv.child(parent, "input");
        Path receipt = dataset.resolve("receipt");
        byte[] original = "proven".getBytes(StandardCharsets.UTF_8);
        MountedCsv.writeOnce(receipt, original, true);
        MountedCsv.writeOnce(receipt, original, true);
        assertThrows(IllegalStateException.class, () -> MountedCsv.writeOnce(receipt, new byte[]{1}, true));
        assertArrayEquals(original, MountedCsv.read(receipt));
        Files.move(dataset, parent.resolve("previous"));
        Files.createDirectory(dataset);
        assertEquals("SNAPSHOT_FILE_DATASET_CHANGED", assertThrows(IllegalStateException.class, root::check).getMessage());
        assertTrue(Files.exists(parent.resolve("previous").resolve("receipt")));
    }
}
