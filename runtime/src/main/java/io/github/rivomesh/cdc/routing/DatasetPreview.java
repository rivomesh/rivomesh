package io.github.rivomesh.cdc.routing;

import io.github.rivomesh.cdc.Cell;
import io.github.rivomesh.cdc.TableSchema;
import java.time.LocalDate;
import java.util.*;

/** Non-sensitive, bounded synthetic examples. Never scan a user's source while editing a task. */
public record DatasetPreview(int total, int unmatched, List<Integer> hits) {
    static DatasetPreview sample(RoutingPlan plan, TableSchema schema, List<TargetLayout.Binding> bindings) {
        int count = 64;
        var indices = new HashMap<TargetLayout.Location,Integer>();
        for (int i=0; i<bindings.size(); i++) indices.put(bindings.get(i).location(),i);
        var hits = new int[bindings.size()];
        int unmatched = 0;
        for (int n=0; n<count; n++) {
            var values = new ArrayList<Cell>(schema.columns.size());
            for (var column : schema.columns) {
                var day = LocalDate.of(2026,1,1).plusDays(n);
                String value = switch (column.type) {
                    case DATE -> day.toString();
                    case DATETIME -> day + "T12:00:00";
                    case TIMESTAMP -> day + "T12:00:00Z";
                    case BYTES -> Base64.getEncoder().encodeToString(new byte[] {(byte)n});
                    case BOOLEAN -> Boolean.toString(n%2 == 0);
                    default -> Integer.toString(n);
                };
                values.add(Cell.value(value));
            }
            try {
                hits[indices.get(plan.route(values).location())]++;
            } catch (IllegalArgumentException miss) {
                if (!Set.of("ROUTE_NO_MATCH","ROUTE_VALUE_INVALID","ROUTE_WINDOW_OUTSIDE_PLAN","ROUTE_CIVIL_TIME_INVALID").contains(miss.getMessage())) throw miss;
                unmatched++;
            }
        }
        return new DatasetPreview(count, unmatched, Arrays.stream(hits).boxed().toList());
    }
}
