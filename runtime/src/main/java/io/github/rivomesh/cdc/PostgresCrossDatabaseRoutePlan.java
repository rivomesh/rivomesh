package io.github.rivomesh.cdc;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import io.github.rivomesh.PipelineConfig;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Arrays;
import java.util.UUID;

import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.WRITE;

/** Publishes and rechecks an exact read-only bridge plan across invocations. */
public final class PostgresCrossDatabaseRoutePlan {
    private static final int FORMAT_VERSION = 1;
    private static final int MAX_PLAN_BYTES = 16 * 1024;

    private PostgresCrossDatabaseRoutePlan() {}

    public record Plan(int formatVersion, UUID operationId, String originalFingerprint, String candidateFingerprint,
                       PostgresCrossDatabaseRoutePreflight.Review review) {}
    public record Result(String state, Plan plan, String documentSha256) {}
    public record Document(Plan plan, String json, String sha256) {}
    public record Approval(String document, String documentSha256, boolean confirmOfflineExclusive) {
        public void validate() {
            if (!confirmOfflineExclusive || document == null || document.length() > MAX_PLAN_BYTES
                    || documentSha256 == null || !documentSha256.matches("[a-f0-9]{64}")
                    || document.getBytes(StandardCharsets.UTF_8).length > MAX_PLAN_BYTES) throw invalid();
        }

        public Plan read(PipelineConfig original, PipelineConfig candidate) throws Exception {
            validate();
            return decode(original, candidate, document.getBytes(StandardCharsets.UTF_8), documentSha256);
        }
    }

    public static Document prepare(PipelineConfig original, PipelineConfig candidate,
                                   PostgresCrossDatabaseRoutePreflight.Review review) throws IOException {
        var plan = new Plan(FORMAT_VERSION, UUID.randomUUID(), original.fingerprint(), candidate.fingerprint(), review);
        byte[] bytes = Codec.JSON.writeValueAsBytes(plan);
        if (bytes.length > MAX_PLAN_BYTES) throw invalid();
        return new Document(plan, new String(bytes, StandardCharsets.UTF_8), Codec.sha256(bytes));
    }

    public static Result export(PipelineConfig original, PipelineConfig candidate, Path file) throws Exception {
        var document = prepare(original, candidate, PostgresCrossDatabaseRoutePreflight.review(original, candidate));
        writeNew(file, document.json().getBytes(StandardCharsets.UTF_8));
        return new Result("PLAN_EXPORTED", document.plan(), document.sha256());
    }

    public static Result verify(PipelineConfig original, PipelineConfig candidate, Path file, String expectedSha256)
            throws Exception {
        var plan = read(original, candidate, file, expectedSha256);
        verifyCurrent(original, candidate, plan);
        return new Result("PLAN_REVERIFIED", plan, expectedSha256);
    }

    static Plan read(PipelineConfig original, PipelineConfig candidate, Path file, String expectedSha256)
            throws Exception {
        if (expectedSha256 == null || !expectedSha256.matches("[a-f0-9]{64}")) throw invalid();
        if (!Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) throw invalid();
        byte[] bytes;
        try (var input = Files.newInputStream(file, READ, LinkOption.NOFOLLOW_LINKS)) {
            bytes = input.readNBytes(MAX_PLAN_BYTES + 1);
        }
        return decode(original, candidate, bytes, expectedSha256);
    }

    private static Plan decode(PipelineConfig original, PipelineConfig candidate, byte[] bytes, String expectedSha256)
            throws Exception {
        if (bytes.length == 0 || bytes.length > MAX_PLAN_BYTES) throw invalid();
        String sha256 = Codec.sha256(bytes);
        if (!expectedSha256.equals(sha256)) throw new IllegalStateException("CROSS_DATABASE_ROUTE_PLAN_DIGEST_CHANGED");
        Plan plan;
        try {
            plan = Codec.JSON.readerFor(Plan.class).with(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                    .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readValue(bytes);
        } catch (IOException malformed) {
            throw invalid();
        }
        if (plan == null || plan.formatVersion != FORMAT_VERSION || plan.operationId == null
                || plan.operationId.version() != 4 || plan.review == null || plan.review.original() == null
                || plan.review.candidate() == null || plan.review.cut() == null || plan.review.cut().sequence() < 0
                || !Arrays.equals(bytes, Codec.JSON.writeValueAsBytes(plan)))
            throw invalid();
        if (!original.fingerprint().equals(plan.originalFingerprint) || !candidate.fingerprint().equals(plan.candidateFingerprint))
            throw new IllegalStateException("CROSS_DATABASE_ROUTE_PLAN_CONFIG_CHANGED");
        return plan;
    }

    static void verifyCurrent(PipelineConfig original, PipelineConfig candidate, Plan plan) throws Exception {
        var current = PostgresCrossDatabaseRoutePreflight.review(original, candidate);
        if (!plan.review.equals(current)) throw new IllegalStateException("CROSS_DATABASE_ROUTE_PLAN_CUT_CHANGED");
    }

    static void writeNew(Path file, byte[] bytes) throws IOException {
        Path destination = file.toAbsolutePath().normalize();
        Path parent = destination.getParent();
        if (parent == null) throw new IOException("CROSS_DATABASE_ROUTE_PLAN_PATH_INVALID");
        try (var directory = FileChannel.open(parent, READ)) {
            Path temporary = Files.createTempFile(parent, ".rivomesh-route-plan-", ".tmp",
                    PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
            try {
                try (var channel = FileChannel.open(temporary, WRITE, LinkOption.NOFOLLOW_LINKS)) {
                    var buffer = ByteBuffer.wrap(bytes);
                    while (buffer.hasRemaining()) channel.write(buffer);
                    channel.force(true);
                }
                // Publishing a hard link makes the complete file visible and never replaces a prior plan.
                try {
                    Files.createLink(destination, temporary);
                } catch (FileAlreadyExistsException exists) {
                    throw new IOException("CROSS_DATABASE_ROUTE_PLAN_EXISTS", exists);
                }
                try {
                    Files.delete(temporary);
                    directory.force(true);
                } catch (IOException | UnsupportedOperationException failure) {
                    throw new IOException("CROSS_DATABASE_ROUTE_PLAN_DURABILITY_UNCONFIRMED", failure);
                }
            } finally {
                Files.deleteIfExists(temporary);
            }
        }
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("CROSS_DATABASE_ROUTE_PLAN_INVALID");
    }
}
