package io.github.rivomesh.platform;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import io.github.rivomesh.Model;
import io.github.rivomesh.api.EmbeddedStorage;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.*;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Instant;
import java.util.*;

import static java.nio.file.LinkOption.NOFOLLOW_LINKS;

/** Compare two offline /app/data copies before starting the candidate. Never opens a database. */
public final class TenantVolumeCheck {
    private TenantVolumeCheck() {}

    public static void main(String[] args) {
        if (args.length != 5) {
            System.err.println("Usage: TenantVolumeCheck <backup-volume> <prepared-volume> <stage> <administrator-id> <login-methods>");
            System.exit(2);
        }
        try {
            verify(Path.of(args[0]),Path.of(args[1]),Path.of(args[2]),args[3],TenantMigration.parseLogins(args[4]));
            System.out.println("TENANT_LOCAL_VOLUME_VERIFIED EXTERNAL_CHECKPOINTS_AND_RECEIPTS_UNVERIFIED");
        } catch (Exception failure) {
            // Paths, controller fields and parse failures can include personal or confidential data.
            System.err.println("TENANT_VOLUME_NOT_VERIFIED");
            System.exit(1);
        }
    }

    static void verify(Path backup, Path prepared, Path stage, String admin, TenantDirectory.Login... methods)
            throws IOException {
        var roots = List.of(backup,prepared,stage);
        for (var root : roots) {
            require(Files.isDirectory(root,NOFOLLOW_LINKS));
            for (var other : roots) if (root != other) require(!root.toRealPath().startsWith(other.toRealPath()));
        }
        var files = inventory(backup,prepared);
        require(files.equals(inventory(prepared,backup)));
        var controller = Path.of("controller/controller.json");
        var audit = EmbeddedStorage.require().fileName("events", EmbeddedStorage.FileKind.DATA);
        for (String name : List.of("tasks","controller/logs","controller/connections","controller/managed-files"))
            require(Files.isDirectory(backup.resolve(name),NOFOLLOW_LINKS));
        for (String name : List.of("controller/node-id","controller/audit/"+audit))
            require(Files.isRegularFile(backup.resolve(name),NOFOLLOW_LINKS) && Files.size(backup.resolve(name)) > 0);

        for (var path : files) {
            Path original = backup.resolve(path), copy = prepared.resolve(path);
            require(!Files.isSameFile(original,copy));
            if (!path.equals(controller)) require(Files.mismatch(original,copy) == -1);
        }
        var plan = TenantMigration.prepare(backup.resolve("controller"),admin,TenantMigration.checkedLogins(methods));
        require(Boolean.FALSE.equals(plan.report().get("replayed")));
        var original = stage.resolve("controller.original");
        var candidate = stage.resolve("controller.candidate");
        var review = stage.resolve("permission-review.json");
        for (var file : List.of(original,candidate,review,prepared.resolve(controller))) {
            require(Files.isRegularFile(file,NOFOLLOW_LINKS));
            require(PosixFilePermissions.toString(Files.getPosixFilePermissions(file)).endsWith("------"));
        }
        require(Arrays.equals(plan.original(), Files.readAllBytes(original)));
        require(Files.mismatch(candidate,prepared.resolve(controller)) == -1);
        var reader = Model.JSON.reader().with(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
        require(reader.readTree(plan.review()).equals(reader.readTree(Files.readAllBytes(review))));

        // Only a new authorization revision and the migration event's ID and time vary on replay.
        var expected = TenantPreflight.parse(new ByteArrayInputStream(plan.candidate()));
        try (var input = Files.newInputStream(candidate,NOFOLLOW_LINKS)) {
            var actual = TenantPreflight.parse(input);
            String revision = actual.at("/accounts/revision").asText();
            require(TaskService.uuid(revision) && !revision.equals(TenantPreflight.read(original).accounts.revision));
            var event = actual.at("/auditOutbox/0");
            require(TaskService.uuid(event.path("id").asText()));
            Instant.parse(event.path("at").asText());
            expected.withObject("/accounts").put("revision",revision);
            expected.withObject("/auditOutbox/0").put("accessRevision",revision)
                    .put("at",event.path("at").asText()).put("id",event.path("id").asText());
            require(expected.equals(actual));
        }
    }

    private static Set<Path> inventory(Path root, Path other) throws IOException {
        var files = new HashSet<Path>();
        try (var paths = Files.walk(root)) {
            for (var it = paths.iterator(); it.hasNext();) {
                var path = it.next();
                if (Files.isDirectory(path,NOFOLLOW_LINKS)) {
                    require(Files.isDirectory(other.resolve(root.relativize(path)),NOFOLLOW_LINKS));
                    continue;
                }
                require(Files.isRegularFile(path,NOFOLLOW_LINKS));
                files.add(root.relativize(path));
            }
        }
        return files;
    }

    private static void require(boolean ok) throws IOException {
        if (!ok) throw new IOException("TENANT_VOLUME_NOT_VERIFIED");
    }
}
