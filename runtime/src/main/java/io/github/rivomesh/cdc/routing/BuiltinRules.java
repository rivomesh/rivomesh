package io.github.rivomesh.cdc.routing;

import io.github.rivomesh.cdc.TableSchema.Type;
import io.github.rivomesh.cdc.routing.RuleCompiler.Context;
import io.github.rivomesh.cdc.routing.RuleCompiler.Definition;
import io.github.rivomesh.cdc.routing.RuleCompiler.Provider;
import io.github.rivomesh.cdc.routing.RuleCompiler.Rule;

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.DateTimeException;
import java.time.DayOfWeek;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.YearMonth;
import java.time.ZoneId;
import java.time.temporal.TemporalAdjusters;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Function;
import java.util.function.IntFunction;

import static java.nio.charset.StandardCharsets.UTF_8;

final class BuiltinRules {
    private BuiltinRules() {}

    static List<Provider<?>> providers() {
        return List.of(new Provider<>("MODULO", 1, Modulo.class, BuiltinRules::modulo),
                new Provider<>("HASH_MOD", 1, Hash.class, BuiltinRules::hash),
                new Provider<>("RANGE", 1, Ranges.class, BuiltinRules::range),
                new Provider<>("LIST", 1, Members.class, BuiltinRules::members),
                new Provider<>("TIME_WINDOW", 1, Window.class, BuiltinRules::window),
                new Provider<>("PIPELINE", 1, Pipeline.class, BuiltinRules::pipeline),
                new Provider<>("FIRST_MATCH", 1, Choice.class, BuiltinRules::firstMatch));
    }

    private static List<String> route(String name) {
        if (LogicalDataset.invalid(name)) throw new IllegalArgumentException("ROUTE_NAME_INVALID");
        return List.of(name);
    }

    private static List<String> optional(String name) {
        return name == null ? List.of() : route(name);
    }

    private static List<String> onNull(List<String> path) {
        if (path.isEmpty()) throw new IllegalArgumentException("ROUTE_NULL_UNMAPPED");
        return path;
    }

    private static IntFunction<Set<List<String>>> names(List<String> values, String nullRoute, String fallback) {
        return limit -> {
            var paths = new HashSet<List<String>>();
            for (var value : values) paths.add(route(value));
            if (nullRoute != null) paths.add(route(nullRoute));
            if (fallback != null) paths.add(route(fallback));
            return paths;
        };
    }

    private static IntFunction<Set<List<String>>> buckets(int count, String nullRoute) {
        return limit -> {
            if (count > limit) throw new IllegalArgumentException("ROUTE_LAYOUT_INCOMPLETE");
            var paths = new HashSet<List<String>>();
            for (int i = 0; i < count; i++) paths.add(route(Integer.toString(i)));
            if (nullRoute != null) paths.add(route(nullRoute));
            return paths;
        };
    }

    private static Rule scalar(RoutingField field, String nullRoute, Function<String, List<String>> apply,
                               IntFunction<Set<List<String>>> outputs) {
        var nullPath = optional(nullRoute);
        return new Rule(row -> {
            String value = field.read(row);
            return value == null ? onNull(nullPath) : apply.apply(value);
        }, outputs);
    }

    private static <T> List<T> required(List<T> values) {
        if (values == null || values.isEmpty() || values.contains(null))
            throw new IllegalArgumentException("ROUTE_ENTRIES_REQUIRED");
        return values;
    }

    private static void checkCount(int count) {
        if (count < 2) throw new IllegalArgumentException("ROUTE_BUCKET_COUNT_INVALID");
    }

    record Modulo(String field, int buckets, String nullRoute) {}

    private static Rule modulo(Context context, Modulo spec) {
        checkCount(spec.buckets);
        var field = context.field(spec.field);
        if (field.type() != Type.INT64 && field.type() != Type.UINT64)
            throw new IllegalArgumentException("ROUTE_INTEGER_REQUIRED");
        var divisor = BigInteger.valueOf(spec.buckets);
        return scalar(field, spec.nullRoute, value -> route(new BigInteger(value).mod(divisor).toString()),
                buckets(spec.buckets, spec.nullRoute));
    }

    record Hash(List<String> fields, int buckets, String nullRoute) {}

    /** SHA256_U64_BE_V1. Both the stable type name and the value are length-prefixed. */
    private static Rule hash(Context context, Hash spec) {
        checkCount(spec.buckets);
        if (new HashSet<>(required(spec.fields)).size() != spec.fields.size())
            throw new IllegalArgumentException("ROUTE_FIELD_DUPLICATE");
        var fields = spec.fields.stream().map(context::field).toList();
        var nullPath = optional(spec.nullRoute);
        return new Rule(row -> {
            MessageDigest digest;
            try { digest = MessageDigest.getInstance("SHA-256"); }
            catch (NoSuchAlgorithmException unavailable) { throw new IllegalStateException(unavailable); }
            boolean hasNull = false;
            for (var field : fields) {
                String value = field.read(row);
                if (value == null) hasNull = true;
                else {
                    frame(digest, field.type().name().getBytes(UTF_8));
                    frame(digest, field.bytes(value));
                }
            }
            if (hasNull) return onNull(nullPath);
            long prefix = ByteBuffer.wrap(digest.digest()).getLong();
            return route(Long.toString(Long.remainderUnsigned(prefix, spec.buckets)));
        }, buckets(spec.buckets, spec.nullRoute));
    }

    private static void frame(MessageDigest digest, byte[] data) {
        digest.update(ByteBuffer.allocate(4).putInt(data.length).array());
        digest.update(data);
    }

    record Members(String field, List<Group> groups, String nullRoute, String fallback) {}
    record Group(String route, List<String> values) {}

    private static Rule members(Context context, Members spec) {
        var field = context.field(spec.field);
        var routes = new HashMap<String, List<String>>();
        for (var group : required(spec.groups)) {
            var path = route(group.route);
            for (var value : required(group.values))
                if (routes.putIfAbsent(field.canonical(value), path) != null)
                    throw new IllegalArgumentException("ROUTE_MEMBER_DUPLICATE");
        }
        var fallback = optional(spec.fallback);
        return scalar(field, spec.nullRoute, key -> routes.getOrDefault(key, fallback),
                names(spec.groups.stream().map(Group::route).toList(), spec.nullRoute, spec.fallback));
    }

    record Ranges(String field, List<Interval> intervals, String nullRoute, String fallback) {}
    record Interval(Bound lower, Bound upper, String route) {}
    record Bound(String value, Boolean inclusive) {
        Bound bind(RoutingField field) {
            if (inclusive == null) throw new IllegalArgumentException("ROUTE_INCLUSION_REQUIRED");
            return new Bound(field.canonical(value), inclusive);
        }
    }

    private static Rule range(Context context, Ranges spec) {
        var field = context.field(spec.field);
        var ranges = new ArrayList<Interval>();
        for (var interval : required(spec.intervals)) {
            var lower = interval.lower == null ? null : interval.lower.bind(field);
            var upper = interval.upper == null ? null : interval.upper.bind(field);
            route(interval.route);
            if (lower != null && upper != null) {
                int cmp = field.compare(lower.value, upper.value);
                if (cmp > 0 || cmp == 0 && !(lower.inclusive && upper.inclusive))
                    throw new IllegalArgumentException("ROUTE_RANGE_EMPTY");
            }
            ranges.add(new Interval(lower, upper, interval.route));
        }
        // At equal starts, a singleton must precede its open successor.
        Comparator<Bound> order = Comparator.comparing(Bound::value, field::compare)
                .thenComparing(Bound::inclusive, Comparator.reverseOrder());
        ranges.sort(Comparator.comparing(Interval::lower, Comparator.nullsFirst(order)));
        for (int i = 1; i < ranges.size(); i++) {
            Bound previous = ranges.get(i - 1).upper, next = ranges.get(i).lower;
            if (previous == null || next == null) throw new IllegalArgumentException("ROUTE_RANGE_OVERLAP");
            int cmp = field.compare(previous.value, next.value);
            if (cmp > 0 || cmp == 0 && previous.inclusive && next.inclusive)
                throw new IllegalArgumentException("ROUTE_RANGE_OVERLAP");
        }
        var fallback = optional(spec.fallback);
        return scalar(field, spec.nullRoute, value -> {
            int low = 0, high = ranges.size();
            while (low < high) {
                int mid = (low + high) >>> 1;
                var entry = ranges.get(mid);
                if (entry.lower != null && outside(field.compare(value, entry.lower.value), entry.lower)) high = mid;
                else if (entry.upper != null && outside(field.compare(entry.upper.value, value), entry.upper)) low = mid + 1;
                else return route(entry.route);
            }
            return fallback;
        }, names(ranges.stream().map(Interval::route).toList(), spec.nullRoute, spec.fallback));
    }

    private static boolean outside(int comparison, Bound bound) {
        return comparison < 0 || comparison == 0 && !bound.inclusive;
    }

    enum Unit { HOUR, DAY, WEEK, MONTH, QUARTER, YEAR }
    record Window(String field, Unit unit, String zone, String nullRoute, List<String> windows) {}

    private static Rule window(Context context, Window spec) {
        var field = context.field(spec.field);
        if (field.type() != Type.DATE && field.type() != Type.DATETIME && field.type() != Type.TIMESTAMP)
            throw new IllegalArgumentException("ROUTE_TEMPORAL_REQUIRED");
        if (spec.unit == null || field.type() == Type.DATE && spec.unit == Unit.HOUR)
            throw new IllegalArgumentException("ROUTE_WINDOW_INVALID");
        if (LogicalDataset.invalid(spec.zone)) throw new IllegalArgumentException("ROUTE_ZONE_REQUIRED");
        ZoneId zone;
        try { zone = ZoneId.of(spec.zone); }
        catch (DateTimeException invalid) { throw new IllegalArgumentException("ROUTE_ZONE_INVALID"); }
        context.pinZone(zone);
        Function<String, List<String>> window = value -> {
            LocalDate date;
            if (field.type() == Type.DATE) date = LocalDate.parse(value);
            else {
                var time = field.type() == Type.TIMESTAMP ? Instant.parse(value).atZone(zone)
                        : civilTime(LocalDateTime.parse(value), zone);
                if (spec.unit == Unit.HOUR)
                    return route(time.withMinute(0).withSecond(0).withNano(0).toOffsetDateTime().toString());
                date = time.toLocalDate();
            }
            return route(switch (spec.unit) {
                case DAY -> date.toString();
                case WEEK -> date.with(TemporalAdjusters.previousOrSame(DayOfWeek.MONDAY)).toString();
                case MONTH -> YearMonth.from(date).toString();
                case QUARTER -> date.getYear() + "-Q" + ((date.getMonthValue() - 1) / 3 + 1);
                case YEAR -> Integer.toString(date.getYear());
                case HOUR -> throw new IllegalStateException("ROUTE_WINDOW_INVALID");
            });
        };
        // A static plan freezes a finite set using representative typed field values.
        var allowed = new HashSet<List<String>>();
        if (spec.windows != null) {
            for (String sample : required(spec.windows))
                if (!allowed.add(window.apply(field.canonical(sample))))
                    throw new IllegalArgumentException("ROUTE_WINDOW_DUPLICATE");
        }
        return scalar(field, spec.nullRoute, value -> {
            var path = window.apply(value);
            if (!allowed.isEmpty() && !allowed.contains(path)) throw new IllegalArgumentException("ROUTE_WINDOW_OUTSIDE_PLAN");
            return path;
        }, limit -> {
            if (allowed.isEmpty()) throw new IllegalArgumentException("ROUTE_WINDOWS_REQUIRED");
            var paths = new HashSet<>(allowed);
            if (spec.nullRoute != null) paths.add(route(spec.nullRoute));
            return paths;
        });
    }

    private static java.time.ZonedDateTime civilTime(LocalDateTime value, ZoneId zone) {
        if (zone.getRules().getValidOffsets(value).size() != 1)
            throw new IllegalArgumentException("ROUTE_CIVIL_TIME_INVALID");
        return value.atZone(zone);
    }

    record Pipeline(List<Definition> steps) {}
    record Choice(List<Branch> branches, String fallback) {}
    record Branch(Integer priority, Definition rule) {}

    private static Rule pipeline(Context context, Pipeline spec) {
        var rules = required(spec.steps).stream().map(context::bind).toList();
        return new Rule(row -> {
            var path = new ArrayList<String>();
            for (var rule : rules) {
                var part = rule.evaluate(row);
                if (part.isEmpty()) return List.of();
                path.addAll(part);
            }
            return List.copyOf(path);
        }, limit -> {
            Set<List<String>> paths = Set.of(List.of());
            for (var rule : rules) {
                var next = new HashSet<List<String>>();
                var parts = rule.paths(limit);
                for (var prefix : paths) for (var part : parts) {
                    var path = new ArrayList<>(prefix);
                    path.addAll(part);
                    next.add(List.copyOf(path));
                    if (next.size() > limit) throw new IllegalArgumentException("ROUTE_LAYOUT_INCOMPLETE");
                }
                paths = next;
            }
            return paths;
        });
    }

    private static Rule firstMatch(Context context, Choice spec) {
        var priorities = new HashSet<Integer>();
        for (var branch : required(spec.branches))
            if (branch.priority == null || !priorities.add(branch.priority))
                throw new IllegalArgumentException("ROUTE_PRIORITY_INVALID");
        var rules = spec.branches.stream().sorted(Comparator.comparing(Branch::priority))
                .map(branch -> context.bind(branch.rule)).toList();
        var fallback = optional(spec.fallback);
        return new Rule(row -> {
            for (var rule : rules) {
                var path = rule.evaluate(row);
                if (!path.isEmpty()) return path;
            }
            return fallback;
        }, limit -> {
            var paths = new HashSet<List<String>>();
            for (var rule : rules) paths.addAll(rule.paths(limit));
            if (!fallback.isEmpty()) paths.add(fallback);
            return paths;
        });
    }
}
