package io.github.rivomesh.cdc;

import io.github.rivomesh.api.JdbcPermissionReview;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/** Read-only permission observations for the relations selected by a flow. */
public final class FlowPermissionReview {
    private static final int MAX_CHECKS = 24;
    private static final long BUDGET_NANOS = TimeUnit.SECONDS.toNanos(3);

    public enum State { OBSERVED, BLOCKED, UNCONFIRMED, NOT_ATTEMPTED }

    public record Check(String target, String object, String action, State state, String evidence, String remedy) {}



    @FunctionalInterface private interface Outcome { Check read(ResultSet row) throws SQLException; }

    private final List<Check> checks = new ArrayList<>();
    private long deadline;
    private boolean truncated;

    public boolean present() { return !checks.isEmpty() || truncated; }

    public Map<String, Object> view() {
        return Map.of("checks", List.copyOf(checks), "truncated", truncated);
    }

    public Check draftSummary(String target) {
        Check pending = null;
        Check observed = null;
        for (Check check : checks) {
            if (!Objects.equals(target, check.target())) continue;
            if (check.state() == State.BLOCKED) return check;
            if (check.state() == State.OBSERVED) observed = check;
            else if (pending == null || pending.state() == State.NOT_ATTEMPTED && check.state() == State.UNCONFIRMED)
                pending = check;
        }
        if (pending != null) return pending;
        if (truncated || observed == null)
            return new Check(target, null, null, State.UNCONFIRMED, "WIZARD_PERMISSION_CHECK_PENDING", null);
        return observed;
    }

    public JdbcPermissionReview productReview() {
        deadline = System.nanoTime() + BUDGET_NANOS;
        return new JdbcPermissionReview() {
            @Override public boolean available() { return FlowPermissionReview.this.available(); }

            @Override public void record(JdbcPermissionReview.Check check) {
                checks.add(convert(check));
            }

            @Override public void query(Connection db, String target, String object, String action,
                                        String sql, Outcome outcome, String... values) {
                inspect(db, target, object, action, sql, rows -> convert(outcome.read(rows)), values);
            }
        };
    }

    private static Check convert(JdbcPermissionReview.Check check) {
        return new Check(check.target(), check.object(), check.action(), State.valueOf(check.state().name()),
                check.evidence(), check.remedy());
    }

    private void inspect(Connection db, String target, String name, String action, String query, Outcome checked, String... values) {
        if (query == null) {
            checks.add(catalogUnavailable(target, name, action));
            return;
        }
        try (var plan = db.prepareStatement(query)) {
            plan.setQueryTimeout(1);
            for (int i = 0; i < values.length; i++) plan.setString(i + 1, values[i]);
            try (var row = plan.executeQuery()) { checks.add(checked.read(row)); }
        } catch (SQLException inaccessible) {
            checks.add(catalogUnavailable(target, name, action));
        }
    }

    private static Check catalogUnavailable(String target, String name, String action) {
        return new Check(target, name, action, State.UNCONFIRMED, "CATALOG_UNAVAILABLE", "REVIEW_CATALOG");
    }

    private boolean available() {
        if (checks.size() < MAX_CHECKS && System.nanoTime() - deadline < 0) return true;
        truncated = true;
        return false;
    }
}
