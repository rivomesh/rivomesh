package io.github.rivomesh.cdc.routing;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.cdc.TableSchema;
import java.util.*;
import java.util.regex.Pattern;

/** Preview only. The confirmed revision contains exact input names, never a live wildcard. */
public record DatasetDiscovery(String sourceId, String database, String namespace, Mode mode,
                               String pattern, Integer first, Integer last) {
    public enum Mode { PREFIX, GLOB, REGEX, NUMBERED }
    private static final Pattern RESTRICTED = Pattern.compile(
            "\\^([A-Za-z0-9_]+)\\[0-9]\\{([1-9]|1[0-8])}([A-Za-z0-9_]*)\\$");
    public DatasetDiscovery {
        if (LogicalDataset.invalid(sourceId) || LogicalDataset.invalid(database) || LogicalDataset.invalid(pattern)
                || pattern.length() > 128 || mode == null) throw new IllegalArgumentException("ROUTE_DISCOVERY_INVALID");
        if (namespace == null) namespace="";
        if (mode == Mode.REGEX && !RESTRICTED.matcher(pattern).matches())
            throw new IllegalArgumentException("ROUTE_DISCOVERY_REGEX_INVALID");
        if (mode == Mode.NUMBERED ? first == null || last == null || first < 0 || last < first
                : first != null || last != null) throw new IllegalArgumentException("ROUTE_DISCOVERY_RANGE_INVALID");
    }

    private boolean matches(String name) {
        return switch (mode) {
            case PREFIX -> name.startsWith(pattern);
            case REGEX -> name.matches(pattern);
            case NUMBERED -> {
                if (!name.startsWith(pattern)) yield false;
                var suffix = name.substring(pattern.length());
                if (!suffix.matches("[0-9]{1,10}")) yield false;
                long value=Long.parseLong(suffix);
                yield value>=first && value<=last;
            }
            case GLOB -> glob(name);
        };
    }

    private boolean glob(String name) {
        int i=0, j=0, star=-1, restart=0;
        while (i<name.length()) {
            if (j<pattern.length() && pattern.charAt(j)=='*') { star=j++; restart=i; }
            else if (j<pattern.length() && (pattern.charAt(j)=='?' || pattern.charAt(j)==name.charAt(i))) { i++; j++; }
            else if (star>=0) { j=star+1; i=++restart; }
            else return false;
        }
        while (j<pattern.length() && pattern.charAt(j)=='*') j++;
        return j==pattern.length();
    }

    public record Preview(List<LogicalDataset.SourceSelection> additions, DatasetRouting proposal,
                          RoutingPlan.Reference reference) {}

    /** Validate a complete, expanded catalog and freeze a proposal without changing the active task. */
    public Preview preview(PipelineConfig current, Collection<TableSchema> available) {
        var prior = current.datasetRouting;
        if (prior == null || prior.grouped() || !sourceId.equals(current.source.clusterId)
                || !current.databases.contains(database)) throw new IllegalArgumentException("ROUTE_DISCOVERY_SCOPE_INVALID");
        var logical = prior.dataset();
        var selected = new LinkedHashSet<>(logical.inputs());
        var added = new TreeMap<String,LogicalDataset.SourceSelection>();
        var tables = new ArrayList<TableSchema>();
        for (var table : available) {
            var input = new LogicalDataset.SourceSelection(sourceId,table.database,table.schema,table.name);
            if (!selected.contains(input)) {
                if (!database.equals(input.database()) || !namespace.equals(input.namespace()) || !matches(table.name)) continue;
                added.put(table.name,input);
            }
            tables.add(table);
        }
        var proposal=prior;
        if (!added.isEmpty()) {
            if (prior.alignment() == DatasetRouting.Alignment.EXPLICIT_MAPPING)
                throw new IllegalArgumentException("ROUTE_NEW_MAPPING_REQUIRED");
            selected.addAll(added.values());
            var expanded = new LogicalDataset(logical.id(),List.copyOf(selected),logical.merge(),logical.distribution(),logical.rule());
            proposal = new DatasetRouting(Math.incrementExact(prior.revision()),expanded,prior.bindings(),
                    prior.alignment(),prior.renames(),prior.conflict(),prior.decisionField(),prior.identityIndex());
        }
        var compiled = proposal.compile(current,tables);
        return new Preview(List.copyOf(added.values()),proposal,compiled.reference());
    }
}
