package io.github.rivomesh.api;

import com.fasterxml.jackson.databind.JsonNode;

import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.function.Supplier;

/** A command executed on a revision-bound saved source under the host's authorization and deadline. */
public interface SavedConnectionCommand {
    default int spiVersion() { return ConnectorProtocol.SPI.version(); }

    List<Operation> operations();

    record Operation(String name, Handler handler, boolean tenantWizard) {
        public Operation(String name, Handler handler) { this(name,handler,false); }
    }

    @FunctionalInterface
    interface Handler {
        Map<String, Object> run(JsonNode request, Context context) throws IOException;
    }

    interface Source {
        String product();
        String endpoint();
        String revision();
        Connection open(String endpoint, Map<String, String> properties) throws SQLException;
        String sqlError(SQLException error);
        Map<String, String> observationProperties();
    }

    interface Context {
        Source bind(String revision) throws IOException;
        void authorize() throws IOException;
        Map<String, Object> observe(Callable<Map<String, Object>> query, Supplier<Map<String, Object>> timeout, int seconds);
    }

    final class Rejected extends IllegalStateException {
        public Rejected(String code) { super(code); }
    }

    static String requiredText(JsonNode request, String field, int maximum) {
        var value = request.path(field);
        if (!value.isTextual() || value.textValue().length() > maximum || value.textValue().isBlank()
                || value.textValue().chars().anyMatch(Character::isISOControl))
            throw new IllegalArgumentException("CONNECTION_REQUEST_INVALID");
        return value.textValue().strip();
    }
}
