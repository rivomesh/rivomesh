package io.github.rivomesh.platform;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import io.github.rivomesh.Model;
import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.api.NativeSnapshotProvider.Preview;
import io.github.rivomesh.api.SnapshotFileProvider;
import io.github.rivomesh.cdc.SnapshotFiles;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.regex.Pattern;

/** Read-only catalog and bounded previews for locally mounted files. */
final class MountedFileWorkspace {
    private static final String STEM = "[a-z_][a-z0-9_]{0,63}";
    // Flat mount convention. Never interpret a partition label as a path.
    private static final Pattern PARTITIONS = Pattern.compile(
            "\\s*SHOW\\s+PARTITIONS\\s+FROM\\s+\\\"(" + STEM + ")\\\"(?:\\s+OFFSET\\s+([0-9]{1,8}))?\\s*;?\\s*", Pattern.CASE_INSENSITIVE);
    private static final Pattern MEMBER = Pattern.compile("([a-z][a-z0-9_]*)__part_([a-z0-9_]+)");
    private static final Pattern DESCRIBE = Pattern.compile(
            "\\s*DESCRIBE\\s+\"(" + STEM + ")\"(?:\\s+OFFSET\\s+([0-9]{1,3}))?(?:\\s+VERSION\\s+([a-f0-9]{64}))?\\s*;?\\s*", Pattern.CASE_INSENSITIVE);
    private static final Pattern SELECT = Pattern.compile(
            "\\s*SELECT\\s+\\*\\s+FROM\\s+(?:(" + STEM + ")|\"(" + STEM + ")\")"
                    + "(?:\\s+LIMIT\\s+([1-9][0-9]{0,8}))?\\s*;?\\s*", Pattern.CASE_INSENSITIVE);
    private static final int RESPONSE_LIMIT = 262_144;
    private static final int COLUMN_LIMIT = 256;

    private MountedFileWorkspace() {}

    static boolean supports(String product) {
        var entry = SnapshotFiles.find(product);
        return entry != null && entry.problem() == null;
    }

    static String preferredPreviewNode(ConnectionRegistry.Definition definition) {
        return SnapshotFiles.require(definition.product()).provider().preferredPreviewNode(definition.endpoint());
    }

    static String status(SnapshotFiles.Entry entry, SnapshotFileProvider.Role role) {
        if (entry.problem() != null) return "PLANNED";
        return entry.provider().verified(role) ? "VERIFIED" : "AVAILABLE";
    }

    static String probe(ConnectionRegistry.Definition definition, ConnectionRegistry.Role role) throws Exception {
        var provider = SnapshotFiles.require(definition.product()).provider();
        return provider.probe(definition.endpoint(), role == ConnectionRegistry.Role.SINK
                ? SnapshotFileProvider.Role.SINK : SnapshotFileProvider.Role.SOURCE);
    }

    static List<ConnectionExplorer.Item> catalog(ConnectionRegistry.Definition definition,
                                                 ConnectionExplorer.BrowseSelection scope, String namespace) {
        try {
            var files = scope.catalog() == null ? List.of(namespace) : files(definition);
            return files.stream().filter(name -> scope.after() == null || name.compareTo(scope.after()) > 0)
                    .limit(scope.limit() + 1L)
                    .map(name -> new ConnectionExplorer.Item(name, scope.catalog() == null ? null : "TABLE", null))
                    .toList();
        } catch (Exception failure) {
            throw new TaskService.Conflict(code(failure, definition.product(), "CONNECTION_EXPLORER_QUERY_FAILED"));
        }
    }

    static NativeSqlWorkspace.Tabular execute(ConnectionRegistry.Definition definition, String input, int limit) {
        try {
            if (input.stripLeading().startsWith("{")) {
                var request = Model.JSON.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(input);
                if (!request.isObject() || request.size() != 1 || !"files".equals(request.path("operation").textValue()))
                    throw new IllegalArgumentException("SNAPSHOT_FILE_WORKSPACE_SELECT_REQUIRED");
                var listed = files(definition);
                return new NativeSqlWorkspace.Tabular(List.of("file"),
                        listed.stream().limit(limit).map(List::of).toList(), null, listed.size() > limit);
            }
            var provider = SnapshotFiles.require(definition.product()).provider();
            SnapshotFileProvider.Preview preview;
            int page;
            var describe = DESCRIBE.matcher(input);
            var partitions = PARTITIONS.matcher(input);
            if (partitions.matches() && provider instanceof SnapshotFileProvider.Inspector) {
                String file = partitions.group(1);
                var member = MEMBER.matcher(file);
                var catalog = files(definition);
                if (!member.matches() || !catalog.contains(file))
                    throw new IllegalArgumentException("SNAPSHOT_FILE_WORKSPACE_SELECT_REQUIRED");
                int offset = partitions.group(2)==null ? 0 : Integer.parseInt(partitions.group(2));
                page = limit;
                var rows = catalog.stream().map(MEMBER::matcher)
                        .filter(m -> m.matches() && m.group(1).equals(member.group(1)))
                        .skip(offset).limit(page+1L).map(m -> List.of(m.group(1),m.group(2),m.group())).toList();
                preview = new SnapshotFileProvider.Preview(List.of("dataset","partition","file"),rows);
            } else if (describe.matches()) {
                if (!(provider instanceof SnapshotFileProvider.Inspector inspector))
                    throw new IllegalArgumentException("SNAPSHOT_FILE_WORKSPACE_SELECT_REQUIRED");
                String name = describe.group(1);
                int offset = describe.group(2)==null ? 0 : Integer.parseInt(describe.group(2));
                if (offset>=COLUMN_LIMIT || !files(definition).contains(name))
                    throw new IllegalArgumentException("SNAPSHOT_FILE_WORKSPACE_SELECT_REQUIRED");
                var info = inspector.describe(definition.endpoint(),name);
                if (info.fields().isEmpty() || info.fields().size()>COLUMN_LIMIT
                        || !info.version().matches("[a-fA-F0-9]{64}") || info.bytes()<0
                        || info.rowGroups()!=null && info.rowGroups()<0)
                    throw new IllegalArgumentException("SNAPSHOT_FILE_WORKSPACE_RESPONSE_INVALID");
                if (describe.group(3) != null && !info.version().equalsIgnoreCase(describe.group(3)))
                    throw new IllegalStateException("SNAPSHOT_FILE_VERSION_CHANGED");
                page = limit;
                var rows = new ArrayList<List<String>>();
                for (int i=offset; i<info.fields().size() && rows.size()<=page; i++) {
                    var field = info.fields().get(i);
                    rows.add(List.of(Integer.toString(i+1),field.name(),field.type(),Long.toString(info.bytes()),
                            info.rowGroups()==null ? "—" : info.rowGroups().toString(),info.version()));
                }
                preview = new SnapshotFileProvider.Preview(
                        List.of("ordinal","column","type","file_bytes","row_groups","sha256"),rows);
            } else if (provider.supportsScopedSelect()) {
                var scoped = WorkspaceSelectLimit.scopedSelect(input, limit + 1,
                        definition.product(), provider::selectableFile);
                page = limit;
                preview = provider.select(definition.endpoint(), scoped.object(), scoped.statement().sql(), page + 1);
            } else {
                var query = SELECT.matcher(input);
                if (!query.matches()) throw new IllegalArgumentException("SNAPSHOT_FILE_WORKSPACE_SELECT_REQUIRED");
                String file = query.group(1) == null ? query.group(2) : query.group(1);
                page = query.group(3) == null ? limit : Math.min(limit, Integer.parseInt(query.group(3)));
                preview = provider.preview(definition.endpoint(), file, page + 1);
            }
            if (preview.columns().isEmpty() || preview.columns().size() > COLUMN_LIMIT
                    || preview.columns().stream().anyMatch(java.util.Objects::isNull))
                throw new IllegalArgumentException("SNAPSHOT_FILE_WORKSPACE_RESPONSE_INVALID");
            var columns = preview.columns().stream().map(Preview::clipCell).toList();
            var rows = new ArrayList<List<String>>();
            int remaining = RESPONSE_LIMIT - columns.stream().mapToInt(MountedFileWorkspace::jsonBytes).sum();
            if (remaining < 0) throw new IllegalArgumentException("SNAPSHOT_FILE_WORKSPACE_RESPONSE_INVALID");
            for (var row : preview.rows()) {
                if (rows.size() == page) break;
                if (row.size() != columns.size()) throw new IllegalArgumentException("SNAPSHOT_FILE_WORKSPACE_RESPONSE_INVALID");
                var cells = new ArrayList<String>(row.size());
                int bytes = 0;
                for (String cell : row) {
                    String value = Preview.clipCell(cell);
                    cells.add(value);
                    bytes += jsonBytes(value);
                }
                if (bytes > remaining) break;
                remaining -= bytes;
                rows.add(Collections.unmodifiableList(cells));
            }
            return new NativeSqlWorkspace.Tabular(columns, List.copyOf(rows), null, preview.rows().size() > rows.size());
        } catch (JsonProcessingException invalid) {
            throw new IllegalArgumentException("SNAPSHOT_FILE_WORKSPACE_SELECT_REQUIRED");
        } catch (IllegalArgumentException invalid) {
            if (invalid.getMessage() != null && invalid.getMessage().matches(definition.product() + "_WORKSPACE_[A-Z_]+"))
                throw invalid;
            throw new TaskService.Conflict(code(invalid, definition.product(), "DATA_WORKSPACE_QUERY_FAILED"));
        } catch (Exception failure) {
            throw new TaskService.Conflict(code(failure, definition.product(), "DATA_WORKSPACE_QUERY_FAILED"));
        }
    }

    static boolean errorCode(String code) {
        return code != null && (code.matches("(?:SNAPSHOT_FILE|FILE_SNAPSHOT)(?:_[A-Z0-9_]{1,64})?")
                || SnapshotFiles.entries().stream().anyMatch(entry -> productCode(code, entry.profile().product())));
    }

    static String code(Throwable failure, String product, String fallback) {
        if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
        for (var cause = failure; cause != null; cause = cause.getCause()) {
            String code = cause instanceof SyncFailure sync ? sync.code : cause.getMessage();
            if (code != null && (code.matches("(?:SNAPSHOT_FILE|FILE_SNAPSHOT)(?:_[A-Z0-9_]{1,64})?") || productCode(code, product)))
                return code;
        }
        return fallback;
    }

    private static boolean productCode(String code, String product) {
        return code.startsWith(product + "_") && code.substring(product.length() + 1).matches("[A-Z0-9_]{1,64}");
    }

    private static List<String> files(ConnectionRegistry.Definition definition) throws Exception {
        return SnapshotFiles.require(definition.product()).provider().list(definition.endpoint()).stream()
                .filter(name -> name != null && name.matches(STEM)).distinct().sorted().toList();
    }

    private static int jsonBytes(String value) {
        return value == null ? 5 : 6 * value.length() + 3;
    }
}
