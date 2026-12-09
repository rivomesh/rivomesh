package io.github.rivomesh.cdc;

import io.github.rivomesh.api.JdbcAdoptedUnique;
import io.github.rivomesh.api.JdbcTargetMaintenance.AdoptionIndex;
import io.github.rivomesh.api.JdbcTargetMaintenance.AdoptionSettings;
import io.github.rivomesh.api.JdbcTargetMaintenance.AdoptionView;
import io.github.rivomesh.api.JdbcTargetMaintenance.Relation;
import io.github.rivomesh.TargetOwnership;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

/** One physically read-only target view, without opening or creating sink metadata. */
public final class TargetAdoptionRead implements AutoCloseable {
    private final JdbcSink sink;
    private final JdbcSink.Settings settings;
    private final Connection connection;
    private final RepairConnectionGuard timeout;
    private final long maximumMillis;
    private final AdoptionView nativeView;
    private boolean snapshot;

    TargetAdoptionRead(JdbcSink sink, JdbcSink.Settings settings, Connection connection,
                         long maximumMillis) throws Exception {
        this(sink, settings, connection, maximumMillis, false);
    }

    TargetAdoptionRead(JdbcSink sink, JdbcSink.Settings settings, Connection connection,
                         long maximumMillis, boolean exclusive) throws Exception {
        this.sink = sink;
        this.settings = settings;
        this.connection = connection;
        this.maximumMillis = maximumMillis;
        timeout = new RepairConnectionGuard(connection, maximumMillis);
        try {
            var profile = new AdoptionSettings(settings.metadataSchema, TargetOwnership.TABLE, TargetOwnership.CURRENT_TABLE,
                    settings.pipelineId, settings.id, List.copyOf(settings.databases.values()), maximumMillis, exclusive);
            nativeView = JdbcTargets.requireMaintenance(settings.productId()).openAdoptionView(connection, profile, this::verify);
        } catch (Exception failure) {
            try {
                close();
            } catch (Exception closing) {
                failure.addSuppressed(closing);
            }
            throw failure;
        }
    }

    /** Take the destination snapshot before the caller releases the source write gate. */
    public boolean pin(List<TableSchema> tables) throws Exception {
        if (snapshot) throw new IllegalStateException("ADOPTION_VIEW_ALREADY_PINNED");
        var relations = new ArrayList<Relation>();
        for (TableSchema table : tables) {
            String schema = destination(table);
            relations.add(new Relation(schema, TargetOwnership.CURRENT_TABLE));
            if (!table.primaryKey.isEmpty()) relations.add(new Relation(schema, table.name));
        }
        boolean alreadyInstalled = nativeView.pin(relations);
        snapshot = true;
        return alreadyInstalled;
    }

    public String blocker(TableSchema table) throws Exception {
        return blocker(table, false, null, null);
    }

    private String blocker(TableSchema table, boolean adopted, String verifiedWriterTrigger, String restoredConstraint) throws Exception {
        if (!snapshot) throw new IllegalStateException("ADOPTION_VIEW_NOT_PINNED");
        verify();
        if (table.primaryKey.isEmpty()) return "ADOPTION_SOURCE_PRIMARY_KEY_REQUIRED";
        String schema = destination(table);
        if (TargetOwnership.reserved(table.name)
                || table.columns.stream().anyMatch(column -> JdbcSink.ROW_ID.equalsIgnoreCase(column.name))) {
            return "ADOPTION_RESERVED_TARGET_IDENTIFIER";
        }
        if (IndexPolicy.plan(table, settings.product, settings.uniquePolicy).stream()
                .anyMatch(index -> "REQUIRES_PLAN".equals(index.action))) {
            return "ADOPTION_INDEX_CONVERSION_REQUIRES_PLAN";
        }
        String nativeBlocker = nativeView.blocker(new Relation(schema, table.name), adopted, verifiedWriterTrigger, restoredConstraint);
        if (nativeBlocker != null) return nativeBlocker;
        try {
            sink.validateShape(connection, table, verifiedWriterTrigger);
        } catch (IllegalStateException failure) {
            String code = failure.getMessage();
            if (code != null && code.matches("TARGET_[A-Z0-9_]+")) return code;
            throw failure;
        }
        return null;
    }

    public void scan(TableSchema table, int rowBytes, Consumer<List<Cell>> visit) throws Exception {
        verify();
        try (PreparedStatement query = connection.prepareStatement(
                sink.validationSql(table), ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY)) {
            query.setQueryTimeout((int) (maximumMillis / 1000));
            query.setFetchSize(8);
            try (ResultSet rows = query.executeQuery()) {
                while (rows.next()) {
                    visit.accept(JdbcTargetRead.readRow(rows, table, settings.product, rowBytes, this::verify).values);
                }
            }
        }
        verify();
    }

    /** Exact native schema and unclaimed namespace evidence from the pinned target view. */
    public String planEvidence(TableSchema table, String journalNamespace) throws Exception {
        return planEvidence(table, journalNamespace, false);
    }

    public JdbcAdoptedUnique.Proposal proposedUnique(TableSchema table) {
        return AdoptedUnique.candidate(table, settings);
    }

    String planEvidence(TableSchema table, String journalNamespace, boolean adopted) throws Exception {
        return planEvidence(table, journalNamespace, adopted, null, null);
    }

    String planEvidence(TableSchema table, String journalNamespace, boolean adopted, String verifiedWriterTrigger,
                         JdbcAdoptedUnique.Receipt restored) throws Exception {
        var candidate = AdoptedUnique.candidate(table, settings);
        String blocker = blocker(table, adopted, verifiedWriterTrigger, restored == null ? null : restored.proposal().constraint());
        if (blocker != null) throw new IllegalStateException(blocker);
        var index = candidate == null ? null : new AdoptionIndex(candidate.ordinaryIndex(), candidate.columns(), candidate.constraint());
        String evidence = nativeView.catalogEvidence(new Relation(destination(table), table.name), table,
                journalNamespace, adopted, index, restored != null);
        verify();
        return evidence;
    }

    private String destination(TableSchema table) {
        return settings.databases.get(table.database);
    }

    public void verify() {
        timeout.verify();
    }

    @Override public void close() throws SQLException {
        try (Connection owned = connection) {
            if (!owned.isClosed() && !owned.getAutoCommit()) owned.rollback();
        } finally {
            timeout.close();
        }
    }
}
