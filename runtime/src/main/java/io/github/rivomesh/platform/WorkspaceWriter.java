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

    WorkspaceWriter(Path trustedRoot) {
        this.trustedRoot = trustedRoot.toAbsolutePath().normalize();
    }

    static boolean supports(String product) { return product != null && PROVIDERS.containsKey(product); }

    static JdbcWorkspaceWriteProvider requireProvider(String product) {
        var provider = product == null ? null : PROVIDERS.get(product);
        if (provider == null) throw new TaskService.Conflict("JDBC_WORKSPACE_PROVIDER_NOT_INSTALLED");
        ConnectorProtocol.SPI.requireSupported(provider.spiVersion());
        return provider;
    }

    JdbcWorkspaceWriteProvider.Identity inspect(ConnectionQueryProfiles.Address address, String login, String credential,
                                                WorkspaceWrites.TableSpec spec, boolean ddl) {
        try {
            return requireProvider(address.product()).inspect(endpoint(address, login, credential), table(spec), ddl);
        } catch (JdbcWorkspaceWriteProvider.Rejection failure) {
            throw new TaskService.Conflict(failure.getMessage());
        }
    }

    JdbcWorkspaceWriteProvider.Outcome execute(ConnectionQueryProfiles.Address address, WorkspaceWrites.Profile profile,
                                               WorkspaceWrites.Change change, JdbcWorkspaceWriteProvider.BeforeCommit beforeCommit) {
        var column = profile.ddlColumn();
        var ddl = column == null ? null : new JdbcWorkspaceWriteProvider.Column(column.name(), type(column.type()));
        var operation = JdbcWorkspaceWriteProvider.Operation.valueOf(change.operation().name());
        var approved = new JdbcWorkspaceWriteProvider.Change(operation, change.key(), change.values(), change.expected());
        return requireProvider(address.product()).execute(endpoint(address, profile.login(), profile.credential()), table(profile.table()),
                profile.identity(), ddl, approved, () -> {
                    try {
                        beforeCommit.verify();
                    } catch (TaskService.Conflict failure) {
                        throw new JdbcWorkspaceWriteProvider.Rejection(failure.getMessage());
                    }
                });
    }

    private Endpoint endpoint(ConnectionQueryProfiles.Address address, String login, String credential) {
        return new Endpoint(address.host(), address.port(), address.database(), login, credential, trustedRoot.toString(),
                "verify-full", "rivomesh-workspace-write");
    }

    private static JdbcWorkspaceWriteProvider.Table table(WorkspaceWrites.TableSpec spec) {
        var fields = spec.fields().entrySet().stream()
                .collect(Collectors.toUnmodifiableMap(Map.Entry::getKey, entry -> type(entry.getValue())));
        return new JdbcWorkspaceWriteProvider.Table(spec.name().schema(), spec.name().name(), spec.key(),
                type(spec.keyType()), fields);
    }

    private static JdbcWorkspaceWriteProvider.Type type(BoundedSelect.Type type) {
        return JdbcWorkspaceWriteProvider.Type.valueOf(type.name());
    }
}
