package io.github.rivomesh.platform;

import java.util.Arrays;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Filters the task view after account and node grants have been applied. */
record TaskListFilter(String query, String archive, String desired) {
    static TaskListFilter read(Map<String, String> fields) {
        String query = fields.getOrDefault("q", "").trim().toLowerCase(Locale.ROOT);
        String archive = fields.getOrDefault("archive", "ALL");
        String desired = fields.get("desired");
        if (query.length() > 128 || query.chars().anyMatch(Character::isISOControl)
                || !Set.of("ACTIVE", "ARCHIVED", "ALL").contains(archive)
                || desired != null && !Set.of("RUNNING", "STOPPED", "PAUSED").contains(desired))
            throw new IllegalArgumentException("TASK_CURSOR_INVALID");
        return new TaskListFilter(query, archive, desired);
    }

    boolean filtered() {
        return !query.isEmpty() || !"ALL".equals(archive) || desired != null;
    }

    boolean matches(Map<String, Object> task) {
        boolean archived = "ARCHIVED".equals(task.get("desired"));
        if ("ACTIVE".equals(archive) && archived || "ARCHIVED".equals(archive) && !archived
                || desired != null && !desired.equals(task.get("desired")))
            return false;
        if (query.isEmpty()) return true;
        String text = String.join(" ", Arrays.stream(new String[]{"id", "ownerNodeId", "sourceDatabase",
                        "sourceCluster", "targetSchema", "sourceType", "targetType"})
                .map(key -> Objects.toString(task.get(key), "")).toList()).toLowerCase(Locale.ROOT);
        return Arrays.stream(query.split("\\s+")).allMatch(text::contains);
    }
}
