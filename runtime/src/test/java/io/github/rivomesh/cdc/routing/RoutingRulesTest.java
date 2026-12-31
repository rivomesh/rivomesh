package io.github.rivomesh.cdc.routing;

import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;
import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.TableSchema;
import io.github.rivomesh.cdc.routing.RuleCompiler.Definition;
import io.github.rivomesh.cdc.routing.RuleCompiler.Rule;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static io.github.rivomesh.cdc.TableSchema.Type.*;
import static io.github.rivomesh.cdc.routing.LogicalDataset.Distribution.*;
import static io.github.rivomesh.cdc.routing.LogicalDataset.MergeMode.*;
import static org.junit.jupiter.api.Assertions.*;

class RoutingRulesTest {
    private static final RuleCompiler COMPILER = new RuleCompiler();

    private static TableSchema schema(TableSchema.Type... types) {
        var table = new TableSchema();
        table.id = "orders";
        table.database = "sales";
        table.name = "orders";
        for (var type : types) {
            var field = TableSchema.Column.projected("f" + table.columns.size(), type, true);
            field.precision = 10;
            field.scale = 2;
            table.columns.add(field);
        }
        return table;
    }

    private static Definition spec(String type, String options) {
        return new Definition(type, 1, Codec.decode(options, com.fasterxml.jackson.databind.JsonNode.class));
    }

    private static Rule rule(TableSchema.Type type, String name, String params) {
        return COMPILER.compile(schema(type), spec(name, params));
    }

    private static List<String> apply(Rule rule, String value) {
        return rule.evaluate(List.of(Cell.value(value)));
    }

    private static void fails(String error, org.junit.jupiter.api.function.Executable operation) {
        assertEquals(error, assertThrows(IllegalArgumentException.class, operation).getMessage());
    }

    @Test void multiTableDatasetFreezesInputsAndRequiresExplicitMerge() {
        var a = new LogicalDataset.SourceSelection("sales", "db", null, "orders_00");
        var b = new LogicalDataset.SourceSelection("sales", "db", "", "orders_01");
        var inputs = new ArrayList<>(List.of(a, b));
        var dataset = new LogicalDataset("orders", inputs, UNION_ALL, SINGLE, null);
        inputs.clear();
        assertEquals(List.of(a, b), dataset.inputs());
        assertEquals(dataset, Codec.decode(Codec.encode(dataset), LogicalDataset.class));
        fails("ROUTE_MERGE_REQUIRED", () -> new LogicalDataset("x", List.of(a, b), NONE, SINGLE, null));
        fails("ROUTE_INPUT_DUPLICATE", () -> new LogicalDataset("x", List.of(a, a), UNION_ALL, SINGLE, null));
        fails("ROUTE_DISTRIBUTION_INVALID", () -> new LogicalDataset("x", List.of(a), NONE, SHARDED, null));
    }

    record Custom(String name) {}

    @Test void providersAreVersionedAndParametersAreStrict() {
        var custom = new RuleCompiler.Provider<>("CUSTOM", 2, Custom.class,
                (ctx, params) -> new Rule(row -> List.of(params.name()), limit -> java.util.Set.of(List.of(params.name()))));
        var compiler = new RuleCompiler(custom);
        var old = spec("CUSTOM", """
                {"name":"east"}""");
        fails("ROUTE_PROVIDER_DUPLICATE", () -> new RuleCompiler(custom, custom));
        fails("ROUTE_PROVIDER_UNKNOWN", () -> compiler.compile(schema(STRING), old));
        var current = new Definition("CUSTOM", 2, old.parameters());
        assertEquals(List.of("east"), apply(compiler.compile(schema(STRING), current), "a"));
        fails("ROUTE_PARAMETERS_INVALID", () -> rule(INT64, "MODULO", """
                {"field":"f0","buckets":2,"unknown":1}"""));
        fails("ROUTE_PARAMETERS_INVALID", () -> rule(INT64, "MODULO", """
                {"field":"f0","buckets":2.5}"""));
        fails("ROUTE_PARAMETERS_INVALID", () -> rule(STRING, "LIST", """
                {"field":"f0","groups":[{"route":"n","values":[123]}]}"""));
    }

    @Test void integerModuloAndSchemaBindingDoNotDependOnLaterMetadataChanges() {
        var schema = schema(INT64);
        var mod = spec("MODULO", """
                {"field":"f0","buckets":7}""");
        var signed = COMPILER.compile(schema, mod);
        schema.columns.getFirst().type = UINT64;
        var unsigned = COMPILER.compile(schema, mod);
        assertEquals(List.of("6"), apply(signed, "-9223372036854775808"));
        assertEquals(List.of("6"), apply(signed, "-1.0"));
        assertEquals(List.of("1"), apply(unsigned, "18446744073709551615"));
        fails("ROUTE_VALUE_INVALID", () -> apply(unsigned, "-1"));
        fails("ROUTE_VALUE_INVALID", () -> apply(unsigned, "18446744073709551616"));
        fails("ROUTE_VALUE_INVALID", () -> apply(signed, "1.5"));
        fails("ROUTE_BUCKET_COUNT_INVALID", () -> rule(INT64, "MODULO", """
                {"field":"f0","buckets":1}"""));
        fails("ROUTE_FIELD_TYPE_UNSUPPORTED", () -> COMPILER.compile(schema(FLOAT64), mod));
    }

    private static Rule hash(TableSchema schema, String... fields) {
        return COMPILER.compile(schema, spec("HASH_MOD", """
                {"fields":%s,"buckets":97,"nullRoute":"unknown"}""".formatted(Codec.encode(fields))));
    }

    @Test void independentBigEndianVectorsDisambiguateTypesLengthsAndOrder() {
        var table = schema(INT64, STRING);
        var row = List.of(Cell.value("-17"), Cell.value("上海"));
        assertEquals(List.of("29"), hash(table, "f0").evaluate(row));
        assertEquals(List.of("26"), hash(table, "f0", "f1").evaluate(row));
        assertEquals(List.of("9"), hash(table, "f1", "f0").evaluate(row));
        var text = hash(schema(STRING, STRING), "f0", "f1");
        assertEquals(List.of("26"), text.evaluate(List.of(Cell.value("ab"), Cell.value("c"))));
        assertEquals(List.of("27"), text.evaluate(List.of(Cell.value("a"), Cell.value("bc"))));
        assertEquals(List.of("13"), apply(hash(schema(BYTES), "f0"), "/wD+"));
        fails("ROUTE_VALUE_INVALID", () -> apply(hash(schema(STRING), "f0"), "\uD800"));
    }

    @Test void missingIsNotNullAndUnreferencedMissingFieldsAreAllowed() {
        var table = schema(STRING, INT64);
        var partial = List.of(Cell.value(null), Cell.missing());
        assertEquals(List.of("unknown"), hash(table, "f0").evaluate(partial));
        fails("ROUTE_FIELD_MISSING", () -> hash(table, "f0", "f1").evaluate(partial));
        fails("ROW_WIDTH_INVALID", () -> hash(table, "f0").evaluate(List.of()));
        var labels = rule(STRING, "LIST", """
                {"field":"f0","groups":[{"route":"empty","values":[""]}],"fallback":"other"}""");
        assertEquals(List.of("empty"), apply(labels, ""));
        assertEquals(List.of("other"), apply(labels, " "));
        fails("ROUTE_NULL_UNMAPPED", () -> apply(labels, null));
    }

    @Test void typedListsRejectEquivalentLiteralsAndNeverSilentlyRound() {
        var number = rule(DECIMAL, "LIST", """
                {"field":"f0","groups":[{"route":"zero","values":["-0.00"]}]}""");
        assertEquals(List.of("zero"), apply(number, "0"));
        fails("ROUTE_NO_MATCH", () -> apply(number, "1.00"));
        fails("ROUTE_VALUE_INVALID", () -> apply(number, "0.001"));
        fails("ROUTE_VALUE_INVALID", () -> apply(number, "1e2147483647"));
        fails("ROUTE_MEMBER_DUPLICATE", () -> rule(DECIMAL, "LIST", """
                {"field":"f0","groups":[{"route":"a","values":["1"]},{"route":"b","values":["1.00"]}]}"""));
        fails("ROUTE_MEMBER_DUPLICATE", () -> rule(BOOLEAN, "LIST", """
                {"field":"f0","groups":[{"route":"a","values":["true","1"]}]}"""));
    }

    @Test void intervalsAreSortedAndHandleSingletonsGapsAndUnboundedEnds() {
        var ranges = rule(DECIMAL, "RANGE", """
                {"field":"f0","intervals":[
                  {"lower":{"value":"0","inclusive":false},"upper":{"value":"2","inclusive":false},"route":"small"},
                  {"lower":{"value":"10","inclusive":true},"route":"large"},
                  {"upper":{"value":"0","inclusive":false},"route":"negative"},
                  {"lower":{"value":"0","inclusive":true},"upper":{"value":"0","inclusive":true},"route":"zero"}
                ],"fallback":"gap"}""");
        assertEquals(List.of("negative"), apply(ranges, "-0.01"));
        assertEquals(List.of("zero"), apply(ranges, "-0"));
        assertEquals(List.of("small"), apply(ranges, "1.99"));
        assertEquals(List.of("gap"), apply(ranges, "2"));
        assertEquals(List.of("large"), apply(ranges, "10"));
        var strings = rule(STRING, "RANGE", """
                {"field":"f0","intervals":[{"lower":{"value":"\ue000","inclusive":true},"route":"high"}]}""");
        assertEquals(List.of("high"), apply(strings, "😀"));
    }

    @Test void invalidRangesFailBeforeRowsAreRead() {
        fails("ROUTE_RANGE_OVERLAP", () -> rule(INT64, "RANGE", """
                {"field":"f0","intervals":[{"upper":{"value":"1","inclusive":true},"route":"a"},
                {"lower":{"value":"1","inclusive":true},"route":"b"}]}"""));
        fails("ROUTE_RANGE_EMPTY", () -> rule(INT64, "RANGE", """
                {"field":"f0","intervals":[{"lower":{"value":"1","inclusive":true},
                "upper":{"value":"1","inclusive":false},"route":"a"}]}"""));
        fails("ROUTE_INCLUSION_REQUIRED", () -> rule(INT64, "RANGE", """
                {"field":"f0","intervals":[{"upper":{"value":"1"},"route":"a"}]}"""));
    }

    @Test void calendarWindowsRespectTheConfiguredZoneAndRejectInvalidCivilTimes() {
        String day = """
                {"field":"f0","unit":"DAY","zone":"America/New_York"}""";
        var instants = rule(TIMESTAMP, "TIME_WINDOW", day);
        assertEquals(List.of("2024-02-29"), apply(instants, "2024-03-01T04:59:59.999Z"));
        assertEquals(List.of("2024-03-01"), apply(instants, "2024-03-01T05:00:00Z"));
        assertEquals(List.of("2023-12-31"), apply(instants, "2024-01-01T00:00:00+02:00"));
        fails("ROUTE_VALUE_INVALID", () -> apply(instants, "2024-01-01 00:00:00"));
        var civil = rule(DATETIME, "TIME_WINDOW", day);
        fails("ROUTE_CIVIL_TIME_INVALID", () -> apply(civil, "2024-03-10 02:30:00"));
        fails("ROUTE_CIVIL_TIME_INVALID", () -> apply(civil, "2024-11-03 01:30:00"));
        assertEquals(List.of("2024-02-29"), apply(rule(DATE, "TIME_WINDOW", day), "2024-02-29"));
        fails("ROUTE_ZONE_REQUIRED", () -> rule(DATE, "TIME_WINDOW", """
                {"field":"f0","unit":"DAY"}"""));
    }

    @Test void yamlAndRestoredJsonComposeMonthThenTenantWithoutUsingSystemTime() throws Exception {
        var dataset = new YAMLMapper().readValue("""
                id: sales
                inputs:
                  - {sourceId: shop, database: db, table: orders}
                merge: NONE
                distribution: SHARDED
                rule:
                  type: PIPELINE
                  version: 1
                  parameters:
                    steps:
                      - type: TIME_WINDOW
                        version: 1
                        parameters: {field: f1, unit: MONTH, zone: Asia/Shanghai}
                      - type: HASH_MOD
                        version: 1
                        parameters: {fields: [f0], buckets: 97}
                """, LogicalDataset.class);
        var restored = Codec.decode(Codec.encode(dataset), LogicalDataset.class);
        for (var plan : List.of(dataset, restored)) {
            var rule = COMPILER.compile(schema(INT64, TIMESTAMP), plan.rule());
            assertEquals(List.of("2025-01", "29"), rule.evaluate(List.of(
                    Cell.value("-17"), Cell.value("2024-12-31T16:00:00Z"))));
        }
    }

    @Test void choiceOrdersByPriorityAndPropagatesInputErrors() {
        String branches = """
                {"branches":[
                  {"priority":20,"rule":{"type":"LIST","version":1,"parameters":{
                    "field":"f0","groups":[{"route":"low","values":["A","B"]}]} }},
                  {"priority":10,"rule":{"type":"LIST","version":1,"parameters":{
                    "field":"f0","groups":[{"route":"high","values":["A"]}]} }}
                ],"fallback":"default"}""";
        var choice = rule(STRING, "FIRST_MATCH", branches);
        assertEquals(List.of("high"), apply(choice, "A"));
        assertEquals(List.of("low"), apply(choice, "B"));
        assertEquals(List.of("default"), apply(choice, "C"));
        fails("ROUTE_PRIORITY_INVALID", () -> rule(STRING, "FIRST_MATCH", branches.replace("20", "10")));
        fails("ROUTE_FIELD_MISSING", () -> choice.evaluate(List.of(Cell.missing())));
    }
}
