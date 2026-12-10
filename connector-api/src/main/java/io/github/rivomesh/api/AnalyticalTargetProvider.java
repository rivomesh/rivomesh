package io.github.rivomesh.api;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.ConfirmedPublisher;
import io.github.rivomesh.cdc.TableSchema;

import java.io.IOException;
import java.util.List;
import java.util.Map;

/** Native versioned materialization with a durable batch receipt and a host-owned journal. */
public interface AnalyticalTargetProvider {
    /** The named engines retain the V1 compatibility profiles. Use PROVIDER for a new engine. */
    enum Engine { DORIS, CLICKHOUSE, PROVIDER, HIVE, GBASE_8A }

    record Profile(String product, String name, String id, Engine engine, String logoResource,
                   List<ConnectorProvider.Option> options) {
        public Profile { options = List.copyOf(options); }
    }

    record Login(String endpoint, String username, String credential) {
        @Override public String toString() { return "Analytical target login"; }
    }

    record Settings(Login login, String pipelineId, String subscriptionId, String generation,
                    String fingerprint, String metadataNamespace, Map<String,String> mappings,
                    AnalyticalRouting routing, AnalyticalBaseline.RowEncoder rowEncoder, Map<String,String> options) {
        public Settings {
            mappings = Map.copyOf(mappings);
            options = Map.copyOf(options);
        }
        @Override public String toString() { return "Analytical target settings"; }
    }

    default int spiVersion() { return ConnectorProtocol.SPI.version(); }
    Profile profile();

    /** Stable engine identity for discovery and admission. */
    default String engineId() {
        var profile = profile();
        return profile.engine() == Engine.PROVIDER ? profile.product() : profile.engine().name();
    }

    default NativeSnapshotProvider.CatalogEvidence catalogEvidence() { return null; }
    /** Optional pairing declaration for snapshot and snapshot-plus-incremental tasks with a local journal. */
    default TaskScope.Pairing taskPairing() { return null; }
    default Wizard consoleWizard() { return null; }
    default String endpointExample() {
        var wizard = consoleWizard();
        return wizard == null ? null : wizard.endpointExample();
    }

    /** Declarative controls for an analytical target's legacy V1 option group. */
    record Wizard(String endpointExample, String optionGroup, String help,
                  List<Field> fields, Map<String, Object> fixedOptions, Baseline baseline,
                  boolean changesOnlySnapshotProgress, String maintenanceCode,
                  Map<String, NativeSnapshotProvider.LocalizedText> messages) {
        public Wizard {
            requireWizardField(optionGroup);
            fields = List.copyOf(fields);
            fixedOptions = Map.copyOf(fixedOptions);
            messages = Map.copyOf(messages);
        }

        /** Reads the wizard packaged in the provider's module. */
        public static Wizard fromResource(Class<?> provider, String resource) {
            try (var input = provider.getResourceAsStream(resource)) {
                if (input == null) throw new IllegalStateException("ANALYTICAL_WIZARD_RESOURCE_MISSING");
                return Codec.JSON.readValue(input, Wizard.class);
            } catch (IOException invalid) {
                throw new IllegalStateException("ANALYTICAL_WIZARD_RESOURCE_INVALID", invalid);
            }
        }
    }

    record Field(String name, String option, String label, String initial, FieldType type,
                 List<Choice> choices, boolean optional, boolean omitZero, String placeholder,
                 Integer minimum, Integer maximum, Integer maxLength, String inputMode,
                 String pattern, String error) {
        public Field {
            requireWizardField(name);
            if (option != null) requireWizardField(option);
            choices = choices == null ? List.of() : List.copyOf(choices);
        }
    }

    enum FieldType { TEXT, INTEGER, KIBIBYTES, CSV, CHECKBOX, ENUM, INTEGER_ENUM, POSITIVE_SAFE_INTEGER }

    record Choice(String value, String label) {}

    record Baseline(String optionGroup, List<String> sourceProducts, Map<String,String> when,
                    String toggleField, List<String> fields, Map<String,String> lockedFields,
                    Map<String,Object> fixedOptions, String hint, String help, String routeError) {
        public Baseline {
            requireWizardField(optionGroup);
            sourceProducts = List.copyOf(sourceProducts);
            when = when == null ? Map.of() : Map.copyOf(when);
            fields = List.copyOf(fields);
            lockedFields = lockedFields == null ? Map.of() : Map.copyOf(lockedFields);
            fixedOptions = fixedOptions == null ? Map.of() : Map.copyOf(fixedOptions);
        }
    }

    private static void requireWizardField(String field) {
        if (field == null || !field.matches("[A-Za-z][A-Za-z0-9_]{0,63}"))
            throw new IllegalArgumentException("ANALYTICAL_WIZARD_FIELD_INVALID");
    }

    void validateLogin(Login login);
    void validateOptions(Map<String,String> options);
    String columnType(TableSchema.Column column);
    default JsonNode indexPlan(TableSchema table, Settings settings) { return null; }
    Map<String,Object> probe(Settings settings) throws Exception;
    ConfirmedPublisher open(Settings settings) throws Exception;
}
