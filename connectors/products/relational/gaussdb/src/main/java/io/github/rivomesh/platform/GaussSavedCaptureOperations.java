package io.github.rivomesh.platform;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.GaussDbCnSlots;
import io.github.rivomesh.api.SavedConnectionCommand;

import java.io.IOException;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static io.github.rivomesh.api.SavedConnectionCommand.requiredText;

/** Saved-connection handlers for slot discovery and provisioning on a pinned source. */
public final class GaussSavedCaptureOperations implements SavedConnectionCommand {
    @Override public List<Operation> operations() {
        return List.of(new Operation("gauss-source-options", GaussSavedCaptureOperations::options,true),
                new Operation("gauss-replication-slot", GaussSavedCaptureOperations::provision,true));
    }

    private static Map<String, Object> options(JsonNode request, Context host) throws IOException {
        if (!request.isObject() || request.size() != 1) throw new IllegalArgumentException("CONNECTION_REQUEST_INVALID");
        String revision = requiredText(request, "expectedRevision", 36);
        var definition = host.bind(revision);
        if (!"GAUSSDB".equals(definition.product())) throw new Rejected("CONNECTION_PRODUCT_MISMATCH");
        var options = host.observe(() -> readGaussSourceOptions(definition),
                () -> { throw new Rejected("CONNECTION_TIMEOUT"); }, 8);
        host.bind(revision);
        return options;
    }

    private static Map<String,Object> provision(JsonNode request, Context host) throws IOException {
        if (!request.isObject() || request.size() != 5) throw new IllegalArgumentException("CONNECTION_REQUEST_INVALID");
        String revision = requiredText(request, "expectedRevision", 36);
        String database = requiredText(request, "database", 128);
        String topology = requiredText(request, "topology", 32);
        String mode = requiredText(request, "mode", 32);
        String slot = GaussDbSlotProvision.slotName(requiredText(request, "requestId", 35));
        if (!Set.of("CENTRALIZED", "DISTRIBUTED", "DISTRIBUTED_DN").contains(topology)
                || !Set.of("INCREMENTAL", "FULL_AND_INCREMENTAL").contains(mode))
            throw new IllegalArgumentException("CONNECTION_REQUEST_INVALID");
        var definition = host.bind(revision);
        if (!"GAUSSDB".equals(definition.product())) throw new Rejected("CONNECTION_PRODUCT_MISMATCH");
        return host.observe(() -> {
            String pinned = GaussDbCnSlots.coordinatorUrl(definition.endpoint());
            try (var connection = definition.open(pinned, Map.of("loginTimeout", "5", "connectTimeout", "5", "socketTimeout", "15"))) {
                return GaussDbSlotProvision.provision(connection, database, topology, mode, slot,
                        () -> GaussDbSlotProvision.inspect(connection, definition.revision(), !pinned.equals(definition.endpoint()), true, false),
                        () -> { host.authorize(); host.bind(revision); });
            } catch (io.github.rivomesh.api.AnalyticalCatalog.Conflict failure) {
                throw new Rejected(failure.getMessage());
            } catch (SQLException failure) {
                return Map.of("slot", slot, "issue", definition.sqlError(failure));
            }
        }, () -> Map.of("slot", slot, "issue", "GAUSSDB_SLOT_CREATE_UNCONFIRMED"), 20);
    }

    private static Map<String, Object> readGaussSourceOptions(Source login) {
        String pinnedUrl = GaussDbCnSlots.coordinatorUrl(login.endpoint());
        boolean multipleAddresses = !pinnedUrl.equals(login.endpoint());
        try {
            return readGaussSourceOptions(login, pinnedUrl, multipleAddresses, true);
        } catch (Rejected firstFailure) {
            if (!multipleAddresses || !Set.of("CONNECTION_NETWORK_UNAVAILABLE", "CONNECTION_TIMEOUT").contains(firstFailure.getMessage()))
                throw firstFailure;
            // Other configured endpoints can still serve catalog reads and full snapshots.
            return readGaussSourceOptions(login, login.endpoint(), true, false);
        }
    }

    private static Map<String, Object> readGaussSourceOptions(Source login, String sqlUrl,
                                                            boolean multipleAddresses, boolean pinnedReachable) {
        try (var connection = login.open(sqlUrl, login.observationProperties())) {
            return GaussDbSlotProvision.inspect(connection, login.revision(), multipleAddresses, pinnedReachable, true);
        } catch (SQLException failure) {
            throw new Rejected(login.sqlError(failure));
        } catch (io.github.rivomesh.api.AnalyticalCatalog.Conflict conflict) {
            throw new Rejected(conflict.getMessage());
        } catch (IllegalArgumentException | IllegalStateException mismatch) {
            throw new Rejected("CONNECTION_PROFILE_MISMATCH");
        }
    }

}
