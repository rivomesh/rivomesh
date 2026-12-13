package io.github.rivomesh.platform;

import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.JdbcWorkspaceWriteProvider;
import io.github.rivomesh.api.RestrictedJdbcQueryProvider.Endpoint;

import java.nio.file.Path;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.stream.Collectors;

/** Binds the saved approval and trust root to the provider's native write session. */
final class WorkspaceWriter {
    private static final Map<String, JdbcWorkspaceWriteProvider> PROVIDERS = ServiceLoader.load(JdbcWorkspaceWriteProvider.class)
            .stream().map(ServiceLoader.Provider::get)
            .collect(Collectors.toUnmodifiableMap(JdbcWorkspaceWriteProvider::product, provider -> provider));

    private final Path trustedRoot;
    private final Path trustDirectory;

    WorkspaceWriter(Path trustedRoot) { this(trustedRoot, null); }

    WorkspaceWriter(Path trustedRoot, Path trustDirectory) {
        this.trustedRoot = trustedRoot == null ? null : trustedRoot.toAbsolutePath().normalize();
        this.trustDirectory = trustDirectory == null ? null : trustDirectory.toAbsolutePath().normalize();
    }

    static boolean supports(String product) { return product != null && PROVIDERS.containsKey(product); }

    static boolean supportsDelete(String product) {
        return supports(product) && requireProvider(product).supportsDelete();
    }

    static boolean supportsDdl(String product) {
        return supports(product) && requireProvider(product).supportsDdl();
    }

    static JdbcWorkspaceWriteProvider requireProvider(String product) {
        var provider = product == null ? null : PROVIDERS.get(product);
        if (provider == null) throw new TaskService.Conflict("JDBC_WORKSPACE_PROVIDER_NOT_INSTALLED");
        ConnectorProtocol.SPI.requireSupported(provider.spiVersion());
        return provider;
    }

    JdbcWorkspaceWriteProvider.Identity inspect(ConnectionQueryProfiles.Address address, String login, String credential,
                                                WorkspaceWrites.TableSpec spec, boolean ddl, boolean allowDelete) {
        try {
            return requireProvider(address.product()).inspect(endpoint(address, login, credential, transport(address)), table(spec, allowDelete), ddl);
        } catch (JdbcWorkspaceWriteProvider.Rejection failure) {
            throw new TaskService.Conflict(failure.getMessage());
        }
    }

    java.util.List<JdbcWorkspaceWriteProvider.SelectedRow> previewFilter(ConnectionQueryProfiles.Address address,
            WorkspaceWrites.Profile profile, JdbcWorkspaceWriteProvider.Filter filter) {
        try {
            return requireProvider(address.product()).previewFilter(endpoint(address, profile.login(), profile.credential(), approvedTransport(profile)),
                    table(profile.table(), profile.allowDelete()), profile.identity(), filter);
        } catch (JdbcWorkspaceWriteProvider.Rejection failure) {
            throw new TaskService.Conflict(failure.getMessage());
        }
    }

    JdbcWorkspaceWriteProvider.Outcome execute(ConnectionQueryProfiles.Address address, WorkspaceWrites.Profile profile,
                                               java.util.List<WorkspaceWrites.Change> changes, JdbcWorkspaceWriteProvider.BeforeCommit beforeCommit) {
        var column = profile.ddlColumn();
        var ddl = column == null ? null : new JdbcWorkspaceWriteProvider.Column(column.name(), type(column.type()));
        var approved = changes.stream().map(change -> new JdbcWorkspaceWriteProvider.Change(
                JdbcWorkspaceWriteProvider.Operation.valueOf(change.operation().name()), change.key(),
                change.values(), change.expected())).toList();
        var provider = requireProvider(address.product());
        var endpoint = endpoint(address, profile.login(), profile.credential(), approvedTransport(profile));
        var table = table(profile.table(), profile.allowDelete());
        JdbcWorkspaceWriteProvider.BeforeCommit guard = () -> {
            try {
                beforeCommit.verify();
            } catch (TaskService.Conflict failure) {
                throw new JdbcWorkspaceWriteProvider.Rejection(failure.getMessage());
            }
        };
        if (approved.size() == 1)
            return provider.execute(endpoint, table, profile.identity(), ddl, approved.getFirst(), guard);
        return provider.executeBatch(endpoint, table, profile.identity(), approved, guard);
    }

    Endpoint reviewedEndpoint(ConnectionQueryProfiles.Address address, String login, String credential) {
        requireProvider(address.product());
        if (login == null || login.isBlank() || credential == null || credential.isEmpty())
            throw new TaskService.Conflict("WORKSPACE_WRITE_CONNECTION_ACCOUNT_REQUIRED");
        return endpoint(address, login, credential, address.transport());
    }

    JdbcWorkspaceWriteProvider.Outcome executeReviewedSql(String product, Endpoint endpoint, String sql,
                                                           JdbcWorkspaceWriteProvider.BeforeCommit beforeCommit) {
        return requireProvider(product).executeReviewedSql(endpoint, sql, beforeCommit);
    }

    String transport(ConnectionQueryProfiles.Address address) {
        if (address.explicitTransport()) return address.transport();
        return address.certificatePath() != null || trustedRoot != null ? "verify-full" : address.transport();
    }

    private static String approvedTransport(WorkspaceWrites.Profile profile) {
        // Existing profiles were always verified, including profiles whose saved JDBC URL specified a weaker mode.
        return profile.transport() == null ? "verify-full" : profile.transport();
    }

    void validateTransport(ConnectionQueryProfiles.Address address, WorkspaceWrites.Profile profile) {
        trustedCertificate(address, approvedTransport(profile));
    }

    private Endpoint endpoint(ConnectionQueryProfiles.Address address, String login, String credential, String mode) {
        var root = trustedCertificate(address, mode);
        return new Endpoint(address.host(), address.port(), address.database(), login, credential,
                root == null ? null : root.toString(), mode, "rivomesh-workspace-write");
    }

    private Path trustedCertificate(ConnectionQueryProfiles.Address address, String mode) {
        if (!mode.equals("verify-ca") && !mode.equals("verify-full")) {
            if (address.certificatePath() != null) throw new TaskService.Conflict("WORKSPACE_WRITE_TLS_MODE_MISMATCH");
            return null;
        }
        if (address.certificatePath() == null) {
            if (trustedRoot != null && java.nio.file.Files.isRegularFile(trustedRoot)) return trustedRoot;
            throw new TaskService.Conflict("WORKSPACE_WRITE_TRUST_REQUIRED");
        }
        return WorkspaceQueryTrust.selectCertificate(trustDirectory, address.certificatePath(),
                "WORKSPACE_WRITE_TRUST_REQUIRED");
    }

    private static JdbcWorkspaceWriteProvider.Table table(WorkspaceWrites.TableSpec spec, boolean allowDelete) {
        var fields = spec.fields().entrySet().stream()
                .collect(Collectors.toUnmodifiableMap(Map.Entry::getKey, entry -> type(entry.getValue())));
        return new JdbcWorkspaceWriteProvider.Table(spec.name().schema(), spec.name().name(), spec.key(),
                type(spec.keyType()), fields, allowDelete);
    }

    private static JdbcWorkspaceWriteProvider.Type type(BoundedSelect.Type type) {
        return JdbcWorkspaceWriteProvider.Type.valueOf(type.name());
    }
}
