package io.github.rivomesh.platform;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import io.github.rivomesh.Model;
import io.github.rivomesh.JdbcConnections;
import io.github.rivomesh.SyncFailure;
import io.github.rivomesh.api.NativeSnapshotProvider;
import io.github.rivomesh.api.ConnectorProtocol;
import io.github.rivomesh.cdc.NativeSnapshots;

import java.net.ConnectException;
import java.net.http.HttpTimeoutException;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeoutException;

final class NativeSnapshotWorkspace {
    static final String MISSING_PROVIDER = "NATIVE_SNAPSHOT_PROVIDER_NOT_INSTALLED";
    private static final String INVALID_QUERY = "DATA_WORKSPACE_REQUEST_INVALID";
    private static final String SPI_UNSUPPORTED = "CONNECTOR_SPI_VERSION_UNSUPPORTED";
    private static final int CELL_LIMIT = 8_192;
    private static final int RESPONSE_LIMIT = 262_144;

    private NativeSnapshotWorkspace() {}

    static String providerProblem(String product) {
        if (!NativeSnapshots.supports(product)) return null;
        var provider = NativeSnapshots.find(product);
        if (provider == null) return MISSING_PROVIDER;
        return ConnectorProtocol.SPI.supports(provider.spiVersion()) ? null : SPI_UNSUPPORTED;
    }

    static boolean available(String product) {
        return NativeSnapshots.supports(product) && providerProblem(product) == null;
    }

    static boolean usesDataWorkspace(String product) {
        return available(product) && NativeSnapshots.require(product).profile().workspace() != NativeSnapshotProvider.Workspace.JDBC;
    }

    static NativeSnapshotProvider.Login login(ConnectionRegistry.Definition definition) {
        return NativeSnapshots.login(definition.endpoint(), definition.username(), definition.credential());
    }

    static NativeSqlWorkspace.Tabular execute(ConnectionRegistry.Definition definition, String input, int limit) {
        var provider = NativeSnapshots.require(definition.product());
        try {
            NativeSnapshotProvider.Preview result;
            if (provider.profile().workspace() == NativeSnapshotProvider.Workspace.SELECT
                    && !input.stripLeading().startsWith("{")) {
                var statement = WorkspaceSelectLimit.nativeSnapshotSelect(input, limit, provider.profile().errorPrefix(), provider::validObject);
                result = provider.select(login(definition), statement.sql(), limit);
            } else {
                var body = Model.JSON.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(input);
                if (body == null || !body.isObject()) throw new IllegalArgumentException(INVALID_QUERY);
                result = provider.query(login(definition), body, limit);
            }
            return bounded(result, limit);
        } catch (JsonProcessingException invalid) {
            throw new IllegalArgumentException(INVALID_QUERY);
        } catch (IllegalArgumentException invalid) {
            if (INVALID_QUERY.equals(invalid.getMessage()) || publicCode(invalid.getMessage())) throw invalid;
            throw new IllegalArgumentException(INVALID_QUERY);
        } catch (Exception failure) {
            throw new TaskService.Conflict(error(failure, "DATA_WORKSPACE_QUERY_FAILED"));
        }
    }

    private static NativeSqlWorkspace.Tabular bounded(NativeSnapshotProvider.Preview preview, int limit) {
        if (preview.columns().isEmpty() || preview.columns().size() > 128)
            throw new TaskService.Conflict("SQL_WORKSPACE_RESPONSE_LIMIT");
        var columns = preview.columns().stream().map(NativeSnapshotWorkspace::cell).toList();
        var retained = new ArrayList<List<String>>();
        int remaining = RESPONSE_LIMIT - columns.stream().mapToInt(NativeSnapshotWorkspace::jsonBytes).sum();
        if (remaining < 0) throw new TaskService.Conflict("SQL_WORKSPACE_RESPONSE_LIMIT");
        for (var row : preview.rows()) {
            if (retained.size() == limit) break;
            if (row.size() != columns.size()) throw new TaskService.Conflict("DATA_WORKSPACE_QUERY_FAILED");
            var values = new ArrayList<String>();
            int bytes = 0;
            for (String item : row) {
                String value = cell(item);
                values.add(value);
                bytes += jsonBytes(value);
            }
            if (bytes > remaining) break;
            remaining -= bytes;
            retained.add(Collections.unmodifiableList(values));
        }
        return new NativeSqlWorkspace.Tabular(columns, List.copyOf(retained), null,
                preview.truncated() || retained.size() < preview.rows().size());
    }

    static String error(Throwable failure, String fallback) {
        for (var cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof InterruptedException) Thread.currentThread().interrupt();
            String code = cause instanceof SyncFailure sync ? sync.code : cause.getMessage();
            if (publicCode(code) || cause instanceof TaskService.Conflict
                    || "DATA_WORKSPACE_OBJECT_NOT_FOUND".equals(code) || "SQL_WORKSPACE_RESPONSE_LIMIT".equals(code)
                    || "CONNECTION_PROFILE_MISMATCH".equals(code)) return code;
            if (cause instanceof JdbcConnections.DriverFailure) return "CONNECTION_DRIVER_UNAVAILABLE";
            if (cause instanceof HttpTimeoutException || cause instanceof SQLTimeoutException || cause instanceof TimeoutException)
                return "CONNECTION_TIMEOUT";
            if (cause instanceof ConnectException) return "CONNECTION_NETWORK_UNAVAILABLE";
            if (cause instanceof SQLException sql && sql.getSQLState() != null) {
                if (sql.getSQLState().startsWith("28")) return "CONNECTION_AUTHENTICATION_REJECTED";
                if (sql.getSQLState().startsWith("08")) return "CONNECTION_NETWORK_UNAVAILABLE";
            }
        }
        return fallback;
    }

    static boolean publicCode(String code) {
        if (code == null) return false;
        if (MISSING_PROVIDER.equals(code) || SPI_UNSUPPORTED.equals(code)) return true;
        return NativeSnapshots.entries().stream().anyMatch(provider -> {
            String prefix = provider.profile().errorPrefix() + "_";
            return code.startsWith(prefix) && code.substring(prefix.length()).matches("[A-Z0-9_]{1,96}");
        });
    }

    private static String cell(String value) {
        return value == null || value.length() <= CELL_LIMIT ? value : value.substring(0, CELL_LIMIT);
    }

    private static int jsonBytes(String value) {
        return value == null ? 5 : 6 * value.length() + 3;
    }
}
