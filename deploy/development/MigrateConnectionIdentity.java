package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rivomesh.Model;

import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.util.*;
import static java.nio.charset.StandardCharsets.US_ASCII;

/** Offline standalone connection migration. Run against a controller directory, never a Raft log. */
public final class MigrateConnectionIdentity {
    public static void main(String[] args) throws Exception {
        if (args.length != 2 || !Set.of("check","apply").contains(args[1])) throw new IllegalArgumentException();
        var root = Path.of(args[0]);
        var directory = root.resolve("connections");
        try (var channel = FileChannel.open(root.resolve("controller.lock"), StandardOpenOption.WRITE);
             var lock = channel.tryLock()) {
            if (lock == null) throw new IllegalStateException("Controller still active");
            var cipher = new ControlCipher(Files.readString(directory.resolve("registry.key")), "local", "connection-registry");
            var originals = new LinkedHashMap<Path,byte[]>();
            var updates = new LinkedHashMap<Path,byte[]>();
            try (var files = Files.newDirectoryStream(directory,"*.connection")) {
                for (var path : files) {
                    if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)) throw new IllegalStateException();
                    var id = path.getFileName().toString().replaceFirst("[.]connection$", "");
                    var key = "connections/" + id;
                    byte[] original = PrivateFiles.read(path, 4*1024*1024);
                    originals.put(path,original);
                    String json = cipher.open(key,new String(original,US_ASCII));
                    var before = SavedConnectionV1.decode(id,json);
                    var document = Model.JSON.readTree(json);
                    boolean changed = false;
                    for (var role : document.path("roles")) {
                        var fields = (ObjectNode) role;
                        changed |= fields.remove("username") != null;
                        changed |= fields.remove("credential") != null;
                    }
                    if (!changed) continue;
                    var sealed = cipher.seal(key,Model.JSON.writeValueAsString(document));
                    var decoded = cipher.open(key,sealed);
                    if (!Model.JSON.readTree(decoded).equals(document)
                            || !before.equals(SavedConnectionV1.decode(id,decoded))) throw new IllegalStateException("Round trip mismatch");
                    updates.put(path,sealed.getBytes(US_ASCII));
                }
            }
            System.out.println("Checked="+originals.size()+" pending="+updates.size());
            if (!args[1].equals("apply") || updates.isEmpty()) return;
            var backup = Files.createTempDirectory(root,"connection-identity-backup-");
            for (var item : originals.entrySet()) PrivateFiles.write(backup.resolve(item.getKey().getFileName()),item.getValue());
            System.out.println("Encrypted backup="+backup.getFileName());
            try {
                for (var item : updates.entrySet()) {
                    PrivateFiles.write(item.getKey(),item.getValue());
                    if (!Arrays.equals(Files.readAllBytes(item.getKey()),item.getValue())) throw new IllegalStateException();
                }
            } catch (Exception failure) {
                for (var item : originals.entrySet()) PrivateFiles.write(item.getKey(),item.getValue());
                throw failure;
            }
            System.out.println("Updated="+updates.size());
        }
    }
}
