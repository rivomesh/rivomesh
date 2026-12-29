package io.github.rivomesh.platform;

import io.github.rivomesh.api.DataWorkspaceProvider.ReadSurface;
import io.github.rivomesh.cdc.DataWorkspaces;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/** Legacy stored shape retained for upgrades. Authorization comes from the current connection ACL. */
record WorkspaceReadAccess(String tenant, String binding, String capability, String version,
                           String operator, String confirmedAt, boolean enabled) {
    static final String DATA = "DATA_V1";
    static final String LIFECYCLE = "KEY_LIFECYCLE_V1";
    static final String MEMBER = "MEMBER_REPLACE_V1";
    static final String OFFSET = "STREAM_OFFSET_V1";
    static final String PUBLISH = "STREAM_PUBLISH_V1";
    static final String REPLACE = "SCALAR_REPLACE_V1";
    static final Set<String> CHANGES = Set.of(REPLACE, MEMBER, LIFECYCLE, PUBLISH, OFFSET);
    static final String GRID = "GRID_CHANGES_V1";
    static final String JDBC = "BOUNDED_SQL_V1";
    static final String PLATFORM = "@platform";

    static String capability(ConnectionRegistry.Definition definition) {
        String product = definition.product();
        if (NativeQueryProfile.connectionRolesOnly(product))
            return JDBC;
        if (ConnectionRegistry.tenantNativeData(product)) return DATA;
        if (!definition.roleEnabled(ConnectionRegistry.Role.SOURCE)) return null;
        if (MessageWorkspace.hasStreamProgress(product) && MessageWorkspace.streamCatalog(product)) return "STREAM_NAMES_V1";
        if (MessageWorkspace.example(product)!=null) return "MESSAGE_METADATA_V1";
        if (MessageWorkspace.hasDirectory(definition) && !MessageWorkspace.hasStreamProgress(product)) return DIRECTORY;
        return MessageWorkspace.streamCatalog(product) ? "STREAM_NAMES_V1" : null;
    }

    static final String DIRECTORY = "MESSAGE_DIRECTORY_V1";
    static final String GROUP_PROGRESS = "MESSAGE_GROUP_PROGRESS_V1";
    static final String POSITION = "MESSAGE_POSITION_V1";
    private static final String LEGACY_MESSAGES = "MESSAGE_METADATA_V1";

    private static List<String> dataOperations(String product) {
        var options = new java.util.ArrayList<>(List.of(DATA));
        if (WorkspaceExtensions.local().scalarReplacement(product)) options.add(REPLACE);
        if (WorkspaceExtensions.local().memberReplacement(product)) options.add(MEMBER);
        if (WorkspaceExtensions.local().keyLifecycle(product)) options.add(LIFECYCLE);
        var provider = DataWorkspaces.find(product);
        if (provider != null) provider.readSurfaces().stream().sorted().map(Enum::name).forEach(options::add);
        return List.copyOf(options);
    }

    /** Installed product features for documentation only. A connection still needs endpoint and ACL checks. */
    static List<String> catalogFeatures(String product) {
        if (MountedFileWorkspace.supports(product)) return List.of("FILE_PREVIEW_V1");
        if (ConnectionRegistry.tenantNativeData(product)) return dataOperations(product);
        if (ConnectionRegistry.tenantSqlProduct(product)) {
            var sql = new java.util.ArrayList<>(List.of(JDBC));
            if (WorkspaceWriter.supports(product)) sql.add(GRID);
            if (WorkspaceWriter.supportsDelete(product)) sql.add("GRID_DELETE_V1");
            if (WorkspaceWriter.supportsDdl(product)) sql.add("GRID_DDL_V1");
            return List.copyOf(sql);
        }
        var features = new java.util.ArrayList<String>();
        if (MessageWorkspace.hasDirectory(product) || MessageWorkspace.streamCatalog(product)) features.add(DIRECTORY);
        if (MessageWorkspace.example(product) != null) features.add(POSITION);
        if (MessageWorkspace.hasGroupProgress(product) || MessageWorkspace.hasStreamProgress(product)) features.add(GROUP_PROGRESS);
        var extensions = WorkspaceExtensions.local();
        if (extensions.publication(product)) features.add(PUBLISH);
        if (extensions.groupOffset(product)) features.add(OFFSET);
        return List.copyOf(features);
    }

    static List<String> operations(ConnectionRegistry.Definition row) {
        var kind = capability(row);
        if (kind == null) return List.of();
        if (JDBC.equals(kind) && WorkspaceExtensions.local().planner(row.product()) != null) return List.of(JDBC, GRID);
        if (DATA.equals(kind)) return dataOperations(row.product());
        if ("STREAM_NAMES_V1".equals(kind) && MessageWorkspace.hasStreamProgress(row.product())) {
            var options = new java.util.ArrayList<>(List.of(kind, GROUP_PROGRESS));
            if (MessageWorkspace.example(row.product()) != null) options.add(POSITION);
            if (WorkspaceExtensions.local().publication(row.product()))
                options.add(PUBLISH);
            return List.copyOf(options);
        }
        if (!LEGACY_MESSAGES.equals(kind)) return List.of(kind);
        var actions = new java.util.ArrayList<String>();
        if (MessageWorkspace.hasDirectory(row)) actions.add(DIRECTORY);
        actions.add(POSITION);
        if (MessageWorkspace.hasGroupProgress(row.product())) actions.add(GROUP_PROGRESS);
        if (row.roleEnabled(ConnectionRegistry.Role.SOURCE)) {
            var extensions = WorkspaceExtensions.local();
            if (extensions.publication(row.product())) actions.add(PUBLISH);
            if (extensions.groupOffset(row.product())) actions.add(OFFSET);
        }
        return List.copyOf(actions);
    }

    static Set<ReadSurface> surfaces(ConnectionRegistry.Definition row) {
        var provider=DataWorkspaces.find(row.product());
        return provider==null ? Set.of() : provider.readSurfaces();
    }

    // Scope the plan generation to the tenant, connection revision and archive fence.
    static String version(ConnectionRegistry.Definition row, String tenant) {
        var fence=row.workspaceAccess();
        return UUID.nameUUIDFromBytes((tenant+"/"+row.id()+"/"+row.revision()+"/"+(fence==null?"":fence.version()))
                .getBytes(java.nio.charset.StandardCharsets.UTF_8)).toString();
    }

    static String version(ConnectionRegistry.Definition row, ConnectionQueryProfiles.ReaderAccess reader) {
        return version(row,reader.tenantAccess()==null?PLATFORM:reader.tenantAccess().tenant());
    }

    static String operation(ConnectionRegistry.Definition row, com.fasterxml.jackson.databind.JsonNode input) {
        String kind = capability(row);
        if ("STREAM_NAMES_V1".equals(kind) && input.has("cursor")) return POSITION;
        if ("STREAM_NAMES_V1".equals(kind) && input.has("resource")) return GROUP_PROGRESS;
        if (LEGACY_MESSAGES.equals(kind) && input.path("resource").has("consumerGroup")) return GROUP_PROGRESS;
        if (LEGACY_MESSAGES.equals(kind)) return input.has("resource") ? DIRECTORY : POSITION;
        return kind;
    }

    // Archive and restore keep the connection revision, but must invalidate prepared requests.
    static WorkspaceReadAccess invalidate(ConnectionRegistry.Definition row, String timestamp) {
        var previous = row.workspaceAccess();
        if (previous == null && capability(row) == null) return null;
        return new WorkspaceReadAccess(previous == null ? PLATFORM : previous.tenant(), row.revision(),
                previous == null ? capability(row) : previous.capability(), UUID.randomUUID().toString(),
                "system", timestamp, false);
    }

    static boolean allows(ConnectionRegistry.Definition row, ConnectionQueryProfiles.ReaderAccess reader) {
        if (reader==null || row.archivedAt()!=null || !reader.mayRead(row.id()) || capability(row)==null) return false;
        var access=reader.tenantAccess();
        return access==null || access.owns(row.id()) && access.canUseTrust(row);
    }
}
