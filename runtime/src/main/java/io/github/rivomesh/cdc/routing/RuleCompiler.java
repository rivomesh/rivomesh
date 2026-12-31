package io.github.rivomesh.cdc.routing;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.cfg.CoercionAction;
import com.fasterxml.jackson.databind.cfg.CoercionInputShape;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.type.LogicalType;
import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.TableSchema;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.IntFunction;

/** Trusted, versioned factories bind fields once. No configuration parsing on the row path. */
public final class RuleCompiler {
    public record Definition(String type, int version, JsonNode parameters) {
        public Definition {
            if (LogicalDataset.invalid(type) || version < 1 || parameters == null || !parameters.isObject())
                throw new IllegalArgumentException("ROUTE_RULE_INVALID");
            parameters = parameters.deepCopy();
        }
        @Override public JsonNode parameters() { return parameters.deepCopy(); }
    }

    /** Output enumeration is lazy and bounded by the number of configured physical bindings. */
    public record Rule(Function<List<Cell>, List<String>> evaluator, IntFunction<Set<List<String>>> outputs) {
        /** An empty path means no match inside a composition. The root never returns one. */
        public List<String> evaluate(List<Cell> row) { return evaluator.apply(row); }

        public Set<List<String>> paths(int limit) {
            var paths = outputs.apply(limit);
            if (paths.isEmpty() || paths.size() > limit) throw new IllegalArgumentException("ROUTE_LAYOUT_INCOMPLETE");
            return paths;
        }
    }

    public record Provider<T>(String type, int version, Class<T> parameters, BiFunction<Context, T, Rule> factory) {
        public Provider {
            if (LogicalDataset.invalid(type) || version < 1 || parameters == null || factory == null)
                throw new IllegalArgumentException("ROUTE_PROVIDER_INVALID");
        }

        private Rule bind(Context context, JsonNode options) {
            try {
                return factory.apply(context, MAPPER.treeToValue(options, parameters));
            } catch (JsonProcessingException e) {
                throw new IllegalArgumentException("ROUTE_PARAMETERS_INVALID");
            }
        }
    }

    private static final JsonMapper MAPPER = JsonMapper.builder()
            .disable(MapperFeature.ALLOW_COERCION_OF_SCALARS)
            .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
            .enable(DeserializationFeature.FAIL_ON_NUMBERS_FOR_ENUMS)
            .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
            .withCoercionConfig(LogicalType.Textual, cfg -> {
                for (var shape : List.of(CoercionInputShape.Integer, CoercionInputShape.Float, CoercionInputShape.Boolean))
                    cfg.setCoercion(shape, CoercionAction.Fail);
            }).build();

    private record Key(String type, int version) {}
    private final Map<Key, Provider<?>> providers;

    public RuleCompiler(Provider<?>... extensions) {
        var registry = new HashMap<Key, Provider<?>>();
        for (var p : BuiltinRules.providers()) register(registry, p);
        for (var p : extensions) register(registry, p);
        providers = Map.copyOf(registry);
    }

    private static void register(Map<Key, Provider<?>> registry, Provider<?> p) {
        if (registry.putIfAbsent(new Key(p.type(), p.version()), p) != null)
            throw new IllegalArgumentException("ROUTE_PROVIDER_DUPLICATE");
    }

    public final class Context {
        private final TableSchema schema;
        private final int depth;

        private final Map<String, String> zones;

        private Context(TableSchema schema, int depth, Map<String, String> zones) {
            this.zones = zones;
            this.schema = schema;
            this.depth = depth;
        }

        public void pinZone(java.time.ZoneId zone) {
            if (!zone.getRules().isFixedOffset())
                zones.put(zone.getId(), java.time.zone.ZoneRulesProvider.getVersions(zone.getId()).lastKey());
        }

        public RoutingField field(String name) {
            int index = schema.column(name);
            var column = schema.columns.get(index);
            return new RoutingField(index, column.type, column.precision, column.scale);
        }

        public Rule bind(Definition spec) {
            if (depth >= 16) throw new IllegalArgumentException("ROUTE_NESTING_LIMIT");
            if (spec == null) throw new IllegalArgumentException("ROUTE_RULE_REQUIRED");
            var provider = providers.get(new Key(spec.type, spec.version));
            if (provider == null) throw new IllegalArgumentException("ROUTE_PROVIDER_UNKNOWN");
            return provider.bind(new Context(schema, depth + 1, zones), spec.parameters);
        }
    }

    public Rule compile(TableSchema schema, Definition definition) {
        return compile(schema, definition, new HashMap<>());
    }

    Rule compile(TableSchema schema, Definition definition, Map<String, String> zones) {
        schema.validate();
        int width = schema.columns.size();
        Rule bound = new Context(schema, 0, zones).bind(definition);
        return new Rule(row -> {
            if (row == null || row.size() != width) throw new IllegalArgumentException("ROW_WIDTH_INVALID");
            var path = bound.evaluate(row);
            if (path.isEmpty()) throw new IllegalArgumentException("ROUTE_NO_MATCH");
            return List.copyOf(path);
        }, bound.outputs);
    }
}
