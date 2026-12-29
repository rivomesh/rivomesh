package io.github.rivomesh.platform;

import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.api.JdbcWorkspaceWriteProvider;
import io.github.rivomesh.api.RestrictedJdbcQueryProvider.Endpoint;

import java.io.IOException;
import java.nio.file.Path;
import java.sql.SQLException;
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

    private final ManagedFiles managedFiles;

    WorkspaceWriter(Path trustedRoot) { this(trustedRoot, null, null); }

    WorkspaceWriter(Path trustedRoot, Path trustDirectory, ManagedFiles managedFiles) {
        this.managedFiles = managedFiles;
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
            return withEndpoint(address, login, credential, transport(address),
                    endpoint -> requireProvider(address.product()).inspect(endpoint, table(spec, allowDelete), ddl));
        } catch (JdbcWorkspaceWriteProvider.Rejection | SQLException failure) {
            throw new TaskService.Conflict(failure.getMessage());
        }
    }

    JdbcWorkspaceWriteProvider.Outcome execute(ConnectionQueryProfiles.Address address, WorkspaceWrites.Profile profile,
                                               java.util.List<WorkspaceWrites.Change> changes, JdbcWorkspaceWriteProvider.BeforeCommit beforeCommit) {
        return execute(address, profile, changes, beforeCommit, false);
    }

    JdbcWorkspaceWriteProvider.Outcome execute(ConnectionQueryProfiles.Address address, WorkspaceWrites.Profile profile,
            java.util.List<WorkspaceWrites.Change> changes, JdbcWorkspaceWriteProvider.BeforeCommit beforeCommit, boolean grid) {
        var column = profile.ddlColumn();
        var ddl = column == null ? null : new JdbcWorkspaceWriteProvider.Column(column.name(), type(column.type()));
        var approved = changes.stream().map(change -> new JdbcWorkspaceWriteProvider.Change(
                JdbcWorkspaceWriteProvider.Operation.valueOf(change.operation().name()), change.key(),
                change.values(), change.expected())).toList();
        var provider = requireProvider(address.product());
        var table = table(profile.table(), profile.allowDelete());
        JdbcWorkspaceWriteProvider.BeforeCommit guard = () -> {
            try {
                beforeCommit.verify();
            } catch (TaskService.Conflict failure) {
                throw new JdbcWorkspaceWriteProvider.Rejection(failure.getMessage());
            }
        };
        return executeWithEndpoint(address, profile.login(), profile.credential(), approvedTransport(profile),
                endpoint -> grid ? provider.executeGrid(endpoint, table, profile.identity(), approved, guard,
                        new io.github.rivomesh.api.RestrictedJdbcQueryProvider.Transport(null,null,
                                address.trustServerCertificate(),io.github.rivomesh.JdbcConnections::open,address.allowPublicKeyRetrieval()))
                        : approved.size() == 1
                        ? provider.execute(endpoint, table, profile.identity(), ddl, approved.getFirst(), guard)
                        : provider.executeBatch(endpoint, table, profile.identity(), approved, guard));
    }

    record ReviewedTarget(ConnectionQueryProfiles.Address address, String login, String credential) {
        String database() { return address.database(); }
        @Override public String toString() { return "Reviewed write target"; }
    }

    ReviewedTarget reviewedTarget(ConnectionQueryProfiles.Address address, String login, String credential) {
        requireProvider(address.product());
        if (login == null || login.isBlank() || credential == null || credential.isEmpty())
            throw new TaskService.Conflict("WORKSPACE_WRITE_CONNECTION_ACCOUNT_REQUIRED");
        validateTransport(address, address.transport());
        return new ReviewedTarget(address, login, credential);
    }

    JdbcWorkspaceWriteProvider.Outcome executeReviewedSql(ReviewedTarget target, String sql,
                                                           JdbcWorkspaceWriteProvider.BeforeCommit beforeCommit) {
        var provider = requireProvider(target.address().product());
        return executeWithEndpoint(target.address(), target.login(), target.credential(), target.address().transport(),
                endpoint -> provider.executeReviewedSql(endpoint, sql, beforeCommit));
    }

    private JdbcWorkspaceWriteProvider.Outcome executeWithEndpoint(ConnectionQueryProfiles.Address address, String login,
            String credential, String mode, java.util.function.Function<Endpoint, JdbcWorkspaceWriteProvider.Outcome> run) {
        try {
            return withEndpoint(address, login, credential, mode, run);
        } catch (SQLException unavailable) {
            return new JdbcWorkspaceWriteProvider.Outcome(JdbcWorkspaceWriteProvider.State.ROLLED_BACK, unavailable.getMessage());
        }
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
        validateTransport(address, approvedTransport(profile));
    }

    private void validateTransport(ConnectionQueryProfiles.Address address, String mode) {
        if (address.managedTrust() == null) {
            trustedCertificate(address, mode);
            return;
        }
        requireVerifiedMode(mode);
        try { ManagedJdbcTrust.requireAvailable(managedFiles, address.managedTrust()); }
        catch (SQLException failure) { throw new TaskService.Conflict(failure.getMessage()); }
    }

    private <T> T withEndpoint(ConnectionQueryProfiles.Address address, String login, String credential, String mode,
                               java.util.function.Function<Endpoint, T> run) throws SQLException {
        if (address.managedTrust() == null)
            return run.apply(endpoint(address, login, credential, mode, trustedCertificate(address, mode)));
        requireVerifiedMode(mode);
        var material = ManagedJdbcTrust.material(managedFiles, address.managedTrust(), true);
        try {
            return run.apply(endpoint(address, login, credential, mode, material.path()));
        } finally {
            try { material.close(); }
            catch (IOException cleanup) {
                System.getLogger(WorkspaceWriter.class.getName()).log(System.Logger.Level.WARNING,
                        "CONNECTION_MANAGED_CA_CLEANUP_FAILED");
            }
        }
    }

    private static void requireVerifiedMode(String mode) {
        if (!mode.equals("verify-full")) throw new TaskService.Conflict("WORKSPACE_WRITE_TLS_MODE_MISMATCH");
    }

    private static Endpoint endpoint(ConnectionQueryProfiles.Address address, String login, String credential,
                                     String mode, Path root) {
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
