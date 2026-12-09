package io.github.rivomesh.api;

import io.github.rivomesh.recovery.FailureEvidence;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;

/** Source-owned format for retained transaction evidence and its authenticated owner receipt. */
public interface RetainedCaptureArchive {
    record Owner(String task, String node, String directory) {
        public Owner {
            if (!identifier(task) || !identifier(node))
                throw new IllegalArgumentException("CAPTURE_EVIDENCE_OWNER_INVALID");
            FailureEvidence.uuid(directory);
        }

        private static boolean identifier(String value) {
            return value != null && value.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}");
        }
    }

    record Cut(String task, String fingerprint, String generation, String checkpointHash,
               long errorGeneration, String boundaryHash, Owner owner) {}

    record ArchivedFile(long bytes, String sha256) {}

    @FunctionalInterface
    interface CustodyCopy {
        void write(String file, byte[] receipt, byte[] original) throws IOException;
    }

    String unavailableCode();
    Path directory(Path directory, boolean create) throws IOException;
    Map<String, Object> existing(Path directory, Cut cut) throws IOException;
    Map<String, String> retain(Path directory, Map<String, Object> report, byte[] frames, Cut cut) throws IOException;
    int copyAuthenticated(Path directory, Owner owner, int maximumRecords, long maximumBytes, CustodyCopy copy)
            throws IOException;
    ArchivedFile describeArchivedFile(byte[] receipt, String task, String originalDirectory, String file)
            throws IOException;
}
