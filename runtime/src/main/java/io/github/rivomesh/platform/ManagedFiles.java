package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.Model;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.UUID;
import java.util.regex.Pattern;

/** MF-01. Small, deployment-owned file resources with immutable versions. */
final class ManagedFiles {
    private static final String PREFIX = "managed-files/";
    private static final String HEAD = PREFIX + "head/";
    static final String CONTENT = PREFIX + "content/";
    private static final String COUNT = PREFIX + "count";
    static final int MAX_BYTES = 1024 * 1024;
    static final int MAX_ENCODED_BYTES = ((MAX_BYTES + 2) / 3) * 4;
    static final int MAX_UPLOAD_BODY_BYTES = MAX_ENCODED_BYTES + 4096;
    private static final int MAX_CONTENT_BYTES = MAX_ENCODED_BYTES + 2048;
    static final int MAX_SEALED_CONTENT_BYTES = ((MAX_CONTENT_BYTES + 28 + 2) / 3) * 4 + 3;
    static final int MAX_VERSIONS = 32;
    private static final int MAX_TOTAL = 512;
    static final String ID = "[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}";
    private static final Pattern PEM = Pattern.compile(
            "-----BEGIN CERTIFICATE-----\\s+[A-Za-z0-9+/=\\r\\n]+-----END CERTIFICATE-----");

    enum Kind { CA, CSV, JSON }
    record Entry(String id, String name, Kind kind, int version, boolean archived, String updatedAt) {}
    record Version(String name, int version, int size, String sha256, String createdAt, String expiresAt) {}
    record Content(Version metadata, String base64) {}
    record Page(List<Entry> files, String next) {}

    private final Path directory;
    private final RatisControlStore ratis;
    private final ControlCipher cipher;
    private final Runnable requireIdentity;

    ManagedFiles(Path directory, RatisControlStore ratis, ControlCipher cipher, Runnable requireIdentity) {
        this.directory = directory;
        this.ratis = ratis;
        this.cipher = cipher;
        this.requireIdentity = requireIdentity;
    }

    record CertificateAlert(String id, String name, int version, String expiresAt) {}
    private List<CertificateAlert> alerts = List.of();
    private Instant nextCheck = Instant.MIN;

    List<CertificateAlert> certificateAlerts(Instant now, AccountGrants.ResourceScope allowed) throws IOException {
        if (!allowed.available()) return List.of();
        var all = certificateAlerts(now);
        return allowed.all() ? all : all.stream().filter(alert -> allowed.contains(alert.id())).toList();
    }

    synchronized List<CertificateAlert> certificateAlerts(Instant now) throws IOException {
        if (now.isBefore(nextCheck)) return alerts;
        var result = new ArrayList<CertificateAlert>();
        String cursor = "";
        do {
            var page = list(cursor);
            for (var file : page.files()) {
                if (file.archived() || file.kind() != Kind.CA) continue;
                String expiry = content(file, file.version()).metadata().expiresAt();
                if (expiry != null && !Instant.parse(expiry).isAfter(now.plusSeconds(30L * 86400)))
                    result.add(new CertificateAlert(file.id(), file.name(), file.version(), expiry));
            }
            cursor = page.next();
        } while (cursor != null);
        result.sort(java.util.Comparator.comparing(CertificateAlert::expiresAt));
        alerts = List.copyOf(result);
        nextCheck = now.plusSeconds(300);
        return alerts;
    }

    synchronized Page list(String after) throws IOException {
        return list(after,AccountGrants.ResourceScope.ALL);
    }

    synchronized Page list(String after, AccountGrants.ResourceScope scope) throws IOException {
        if (!after.isEmpty()) requireId(after);
        requireIdentity.run();
        List<Entry> page = new ArrayList<>();
        if (ratis != null) {
            String cursor = after.isEmpty() ? "" : HEAD + after;
            while (page.size() < 51) {
                var batch = ratis.scan(HEAD,cursor,51);
                for (var item : batch) {
                    cursor = item.key();
                    if (scope.contains(cursor.substring(HEAD.length())))
                        page.add(decode(cursor,item.value(),Entry.class));
                    if (page.size() == 51) break;
                }
                if (batch.size() < 51) break;
            }
        } else if (Files.exists(directory)) {
            try (var entries = Files.list(directory)) {
                for (String id : entries.map(Path::getFileName).map(Path::toString)
                        .filter(name -> name.startsWith("head-")).map(name -> name.substring(5))
                        .filter(id -> id.matches(ID) && id.compareTo(after) > 0 && scope.contains(id)).sorted().limit(51).toList())
                    page.add(entry(id));
            }
        }
        return page.size() == 51 ? new Page(List.copyOf(page.subList(0, 50)), page.get(49).id())
                : new Page(List.copyOf(page), null);
    }

    synchronized Entry upload(String id, JsonNode input, RatisControlStore.Change authority) throws IOException {
        return upload(id,input,authority,null);
    }

    @FunctionalInterface
    interface BindOwner { void persist(boolean published, List<RatisControlStore.Change> writes) throws IOException; }

    synchronized Entry upload(String id, JsonNode input, RatisControlStore.Change authority, BindOwner bind) throws IOException {
        return upload(id,input,authority,bind,null,null);
    }

    synchronized Entry upload(String id, JsonNode input, RatisControlStore.Change authority, BindOwner bind,
                              AccountGrants.ResourceScope owned, Long byteLimit) throws IOException {
        requireIdentity.run();
        if (bind != null && id == null) throw new TaskService.Conflict("TENANT_LOCAL_REQUIRED");
        boolean create = id == null || bind != null;
        if (id == null) id = UUID.randomUUID().toString();
        requireId(id);
        var saved = value(HEAD + id);
        var prior = decode(HEAD + id, saved, Entry.class);
        if (create && prior != null) {
            if (bind == null) throw new TaskService.Conflict("MANAGED_FILE_CHANGED");
            bind.persist(true,List.of());
            if (prior.kind() != kind(text(input,"kind",4)))
                throw new TaskService.Conflict("MANAGED_FILE_CHANGED");
            var original = content(prior,1);
            if (!original.metadata().name().equals(input.path("name").textValue())
                    || !original.base64().equals(input.path("base64").textValue()))
                throw new TaskService.Conflict("MANAGED_FILE_CHANGED");
            return prior;
        }
        if (!create && prior == null) throw new NoSuchElementException("MANAGED_FILE_GONE");
        if (prior != null && (prior.archived() || expected(input) != prior.version()))
            throw new TaskService.Conflict("MANAGED_FILE_CHANGED");
        int version = prior == null ? 1 : prior.version() + 1;
        if (version > MAX_VERSIONS) throw new TaskService.Conflict("MANAGED_FILE_LIMIT");

        Kind kind = prior == null ? kind(text(input, "kind", 4)) : prior.kind();
        String name = text(input, "name", 160);
        if (name.equals(".") || name.equals("..") || name.chars().anyMatch(
                c -> Character.isISOControl(c) || c == '/' || c == '\\'))
            throw new IllegalArgumentException("MANAGED_FILE_INVALID");
        var encoded = input.path("base64");
        if (!encoded.isTextual()) throw new IllegalArgumentException("MANAGED_FILE_INVALID");
        String base64 = encoded.textValue();
        if (base64.length() > MAX_ENCODED_BYTES) throw new IllegalArgumentException("MANAGED_FILE_TOO_LARGE");
        byte[] bytes;
        try { bytes = Base64.getDecoder().decode(base64); }
        catch (IllegalArgumentException invalid) { throw new IllegalArgumentException("MANAGED_FILE_INVALID"); }
        if (bytes.length == 0) throw new IllegalArgumentException("MANAGED_FILE_EMPTY");
        if (bytes.length > MAX_BYTES) throw new IllegalArgumentException("MANAGED_FILE_TOO_LARGE");
        String expiresAt = validate(kind, bytes);
        // Capture the counter before measuring bytes so concurrent versions invalidate the CAS.
        var count = ratis == null ? null : ratis.value(COUNT);
        if (byteLimit != null) {
            long usage = bytes.length;
            for (String file : owned.ids()) {
                // Ownership can be durable just before the first head becomes visible.
                if (value(HEAD + requireId(file)).revision() == 0) {
                    if (file.equals(id)) continue;
                    String key = contentKey(file,1);
                    var staged = decode(key,value(key),Content.class);
                    if (staged == null) throw new TaskService.Conflict("MANAGED_FILE_GONE");
                    usage += staged.metadata().size();
                } else {
                    for (var item : versions(file)) usage += item.size();
                }
            }
            TenantDirectory.Quota.FILE_BYTES.check(byteLimit,usage);
        }
        String now = Instant.now().toString();
        if (bind != null) {
            String key = contentKey(id,1);
            var staged = decode(key,value(key),Content.class);
            if (staged != null) {
                if (!staged.metadata().name().equals(name) || !staged.base64().equals(base64))
                    throw new TaskService.Conflict("MANAGED_FILE_CHANGED");
                now = staged.metadata().createdAt();
            }
        }
        var head = new Entry(id, name, kind, version, false, now);
        var content = new Content(new Version(name, version, bytes.length, digest(bytes), now, expiresAt), base64);
        String contentKey = contentKey(id, version);
        if (ratis != null) {
            int total = count.value() == null ? 0 : Integer.parseInt(count.value());
            if (total >= MAX_TOTAL) throw new TaskService.Conflict("MANAGED_FILE_LIMIT");
            var writes = List.of(change(HEAD + id, saved.revision(), head), change(contentKey, 0, content),
                    new RatisControlStore.Change(COUNT, count.revision(), Integer.toString(total + 1)));
            if (bind != null) bind.persist(false,writes);
            else mutate(writes,authority);
        } else {
            PrivateFiles.directory(directory);
            try (var files = Files.list(directory)) {
                if (files.filter(path -> path.getFileName().toString().startsWith("content-")).count() >= MAX_TOTAL
                        && !Files.exists(local(contentKey))) throw new TaskService.Conflict("MANAGED_FILE_LIMIT");
            }
            PrivateFiles.write(local(contentKey), Model.JSON.writeValueAsBytes(content));
            // The head is the visibility boundary. A retry can finish after either durable write.
            if (bind != null) bind.persist(false,List.of());
            PrivateFiles.write(local(HEAD + id), Model.JSON.writeValueAsBytes(head));
        }
        nextCheck = Instant.MIN;
        return head;
    }

    synchronized Entry archive(String id, JsonNode input, RatisControlStore.Change authority) throws IOException {
        String key = HEAD + requireId(id);
        var saved = value(key);
        var prior = decode(key, saved, Entry.class);
        if (prior == null) throw new NoSuchElementException("MANAGED_FILE_GONE");
        if (expected(input) != prior.version()) throw new TaskService.Conflict("MANAGED_FILE_CHANGED");
        if (prior.archived()) return prior;
        var archived = new Entry(id, prior.name(), prior.kind(), prior.version(), true, Instant.now().toString());
        if (ratis == null) PrivateFiles.write(local(key), Model.JSON.writeValueAsBytes(archived));
        else mutate(List.of(change(key, saved.revision(), archived)), authority);
        nextCheck = Instant.MIN;
        return archived;
    }

    synchronized List<Version> versions(String id) throws IOException {
        var head = entry(id);
        List<Version> versions = new ArrayList<>();
        for (int v = head.version(); v > 0; v--) versions.add(content(head, v).metadata());
        return versions;
    }

    synchronized Content download(String id, int version) throws IOException {
        return content(entry(id), version);
    }

    Entry entry(String id) throws IOException {
        String key = HEAD + requireId(id);
        var result = decode(key, value(key), Entry.class);
        if (result == null) throw new NoSuchElementException("MANAGED_FILE_GONE");
        return result;
    }

    private Content content(Entry head, int version) throws IOException {
        if (version < 1 || version > head.version()) throw new NoSuchElementException("MANAGED_FILE_GONE");
        String key = contentKey(head.id(), version);
        var result = decode(key, value(key), Content.class);
        if (result == null) throw new IOException("MANAGED_FILE_VERSION_MISSING");
        return result;
    }

    private RatisControlStore.Value value(String key) throws IOException {
        requireIdentity.run();
        if (ratis != null) return ratis.value(key);
        var path = local(key);
        return Files.exists(path) ? new RatisControlStore.Value(1,
                new String(PrivateFiles.read(path, key.startsWith(CONTENT) ? MAX_CONTENT_BYTES
                        : RatisControlStore.MAX_VALUE_BYTES), StandardCharsets.UTF_8))
                : new RatisControlStore.Value(0, null);
    }

    private <T> T decode(String key, RatisControlStore.Value value, Class<T> type) throws IOException {
        if (value.revision() == 0) return null;
        return Model.JSON.readValue(cipher == null ? value.value() : cipher.open(key, value.value()), type);
    }

    private RatisControlStore.Change change(String key, long revision, Object data) throws IOException {
        return new RatisControlStore.Change(key, revision, cipher.seal(key, Model.JSON.writeValueAsString(data)));
    }

    private void mutate(List<RatisControlStore.Change> changes, RatisControlStore.Change authority) throws IOException {
        var batch = new ArrayList<>(changes);
        if (authority != null) batch.add(authority);
        if (ratis.mutate(new RatisControlStore.Mutation(UUID.randomUUID(), batch)).status()
                != RatisControlStore.Status.APPLIED) throw new TaskService.Conflict("MANAGED_FILE_CHANGED");
    }

    private Path local(String key) {
        return directory.resolve(key.substring(PREFIX.length()).replace('/', '-'));
    }

    private static String contentKey(String id, int version) { return CONTENT + id + "/" + version; }

    private static String requireId(String id) {
        if (!id.matches(ID)) throw new IllegalArgumentException("MANAGED_FILE_INVALID");
        return id;
    }

    private static Kind kind(String value) {
        try { return Kind.valueOf(value); }
        catch (IllegalArgumentException invalid) { throw new IllegalArgumentException("MANAGED_FILE_INVALID"); }
    }

    private static int expected(JsonNode input) {
        JsonNode value = input.path("expectedVersion");
        if (!value.isIntegralNumber() || !value.canConvertToInt() || value.asInt() < 1)
            throw new IllegalArgumentException("MANAGED_FILE_INVALID");
        return value.asInt();
    }

    private static String text(JsonNode input, String key, int max) {
        var value = input.path(key);
        if (!value.isTextual() || value.asText().isBlank() || value.asText().length() > max)
            throw new IllegalArgumentException("MANAGED_FILE_INVALID");
        return value.asText();
    }

    private static String validate(Kind kind, byte[] bytes) {
        String error = switch (kind) {
            case CA -> "MANAGED_FILE_CA_INVALID";
            case CSV -> "MANAGED_FILE_CSV_INVALID";
            case JSON -> "MANAGED_FILE_JSON_INVALID";
        };
        try {
            if (kind == Kind.CA && bytes[0] == 0x30) {
                var input = new ByteArrayInputStream(bytes);
                var cert = (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(input);
                if (cert.getBasicConstraints() >= 0 && input.available() == 0) return cert.getNotAfter().toInstant().toString();
                throw new IllegalArgumentException(error);
            }
            String text = StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(bytes)).toString();
            if (kind == Kind.JSON && !text.isBlank()) {
                if (text.charAt(0) == '\uFEFF') text = text.substring(1);
                JsonNode value = Model.JSON.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(text);
                if (value != null && !value.isMissingNode()) return null;
            }
            if (kind == Kind.CSV && !text.isBlank() && text.indexOf(0) < 0) return null;
            if (kind == Kind.CA) {
                var pem = PEM.matcher(text);
                var factory = CertificateFactory.getInstance("X.509");
                Instant expires = null;
                int end = 0;
                while (pem.find()) {
                    if (!text.substring(end, pem.start()).isBlank()) break;
                    var cert = (X509Certificate) factory.generateCertificate(
                            new ByteArrayInputStream(pem.group().getBytes(StandardCharsets.US_ASCII)));
                    if (cert.getBasicConstraints() < 0) break;
                    var expiry = cert.getNotAfter().toInstant();
                    if (expires == null || expiry.isBefore(expires)) expires = expiry;
                    end = pem.end();
                }
                if (expires != null && text.substring(end).isBlank()) return expires.toString();
            }
        } catch (CertificateException | IOException invalid) {
            throw new IllegalArgumentException(error);
        }
        throw new IllegalArgumentException(error);
    }

    static String digest(byte[] bytes) {
        try { return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes)); }
        catch (NoSuchAlgorithmException impossible) { throw new IllegalStateException(impossible); }
    }
}
