package io.github.rivomesh.cdc;

import io.github.rivomesh.PostgresqlTargetProtocol;
import io.github.rivomesh.api.JdbcAdoptedUnique;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.function.Supplier;

/** Restores exactly the one business UNIQUE described by an existing-target adoption plan. */
final class PostgresAdoptedUnique implements JdbcAdoptedUnique {
    static final PostgresAdoptedUnique INSTANCE = new PostgresAdoptedUnique();
    private static final String NAME = "rm_sink_adopted_unique";
    private static final int MAXIMUM_TEXT_KEY_CHARACTERS = 320;

    private PostgresAdoptedUnique() {}

    @Override
    public Proposal candidate(TableSchema table, List<PlannedIndex> planned) {
        if (planned.isEmpty()) return null;
        PlannedIndex index = planned.getFirst();
        Proposal proposal = index.proposal();
        if (planned.size() != 1 || !"DOWNGRADE_UNIQUE".equals(index.action()) || proposal.columns().size() != 1
                || table.primaryKey.contains(proposal.columns().getFirst())) {
            throw failure("ADOPTION_PLAN_SOURCE_INDEX_UNSUPPORTED");
        }
        TableSchema.Column key = table.columns.get(table.column(proposal.columns().getFirst()));
        boolean integer = key.type == TableSchema.Type.INT64 && "bigint".equals(key.sourceType);
        boolean text = key.type == TableSchema.Type.STRING && key.sourceType != null && key.sourceType.startsWith("varchar(")
                && key.length > 0 && key.length <= MAXIMUM_TEXT_KEY_CHARACTERS
                && "utf8mb4".equals(key.charset) && "utf8mb4_0900_bin".equals(key.collation);
        if ((!integer && !text) || key.generationKind != null) {
            throw failure("ADOPTION_PLAN_SOURCE_INDEX_UNSUPPORTED");
        }
        return proposal;
    }

    @Override
    public Receipt verifyExisting(Connection c, Target target, TableSchema table, Adoption adoption,
                                  Supplier<Proposal> candidate) throws Exception {
        Receipt receipt = find(c, target);
        if (receipt == null || !table.id.equals(receipt.tableId())) return null;
        Proposal proposal = candidate.get();
        if (adoption == null || !receipt.adoptionSha256().equals(adoption.receiptSha256())
                || !receipt.generation().equals(adoption.generation())
                || !receipt.proposal().equals(proposal)
                || !receipt.ordinarySha256().equals(ordinaryHash(c, target.schema(), table, proposal, true))
                || !receipt.nativeSha256().equals(restoredHash(c, target.schema(), table, proposal))) {
            throw failure("ADOPTED_UNIQUE_RECEIPT_CHANGED");
        }
        return receipt;
    }

    @Override
    public boolean openRestoreReceipt(Connection c, Target target) throws SQLException {
        if (!ledgerExists(c, target.metadata())) return false;
        try (Statement sql = c.createStatement()) { sql.execute("SET LOCAL search_path TO pg_catalog"); }
        return true;
    }

    @Override
    public Outcome install(Connection c, Target target, TableSchema table, Adoption adoption, Proposal proposal,
                           Receipt before, Approval approval, Check verify) throws Exception {
        if (proposal == null) throw failure("ADOPTED_UNIQUE_CANDIDATE_REQUIRED");
        if (before != null) {
            if (!approval.equals(before.approval())) throw failure("ADOPTED_UNIQUE_APPROVAL_CONFLICT");
            verify.verify(before);
            c.rollback();
            return new Outcome(before, true);
        }
        PostgresTargetMaintenance.INSTANCE.requireSafeDdlSession(c, "ADOPTED_UNIQUE");
        String ordinaryHash = ordinaryHash(c, target.schema(), table, proposal, false);
        String relation = relation(target);
        try (Statement sql = c.createStatement()) {
            sql.execute("CREATE TABLE " + relation + " (pipeline_id VARCHAR(128) NOT NULL,subscription_id VARCHAR(128) NOT NULL,"
                    + "receipt_sha256 VARCHAR(64) NOT NULL,receipt TEXT NOT NULL,PRIMARY KEY(pipeline_id,subscription_id))");
        }
        PostgresTargetMaintenance.INSTANCE.installUniqueConstraint(c, target.schema(), table.name,
                proposal.constraint(), proposal.columns());
        String nativeHash = restoredHash(c, target.schema(), table, proposal);
        Receipt receipt = new Receipt(approval, adoption.receiptSha256(), adoption.generation(),
                table.id, proposal, ordinaryHash, nativeHash);
        String body = Codec.encode(receipt);
        if (PostgresTargetMaintenance.execute(c, "INSERT INTO " + relation + " VALUES (?,?,?,?)", target.pipeline(), target.subscription(),
                Codec.sha256(body), body) != 1 || !receipt.equals(find(c, target))) {
            throw failure("ADOPTED_UNIQUE_RECEIPT_CHANGED");
        }
        verify.verify(receipt);
        try {
            c.commit();
        } catch (SQLException unknown) {
            throw failure("ADOPTED_UNIQUE_COMMIT_UNKNOWN");
        }
        return new Outcome(receipt, false);
    }

    private static String ordinaryHash(Connection c, String schema, TableSchema table, Proposal proposal,
                               boolean restored) throws Exception {
        String hash = PostgresTargetMaintenance.INSTANCE.observeOrdinaryIndex(c, schema, table, table.name,
                proposal.ordinaryIndex(), proposal.columns(), proposal.constraint(), restored);
        PostgresTargetMaintenance.INSTANCE.verifyAdoptedTextIndex(c, schema, table, proposal.columns().getFirst(), proposal.ordinaryIndex());
        return hash;
    }

    private static String restoredHash(Connection c, String schema, TableSchema table, Proposal proposal) throws Exception {
        String constraint = proposal.constraint();
        PostgresTargetMaintenance.INSTANCE.verifyAdoptedTextIndex(c, schema, table, proposal.columns().getFirst(), constraint);
        return PostgresTargetMaintenance.INSTANCE.restoredConstraint(c, schema, table.name, constraint, proposal.columns());
    }

    private static Receipt find(Connection c, Target target) throws Exception {
        if (!ledgerExists(c, target.metadata())) return null;
        String relation = relation(target);
        try (Statement sql = c.createStatement()) { sql.execute("LOCK TABLE ONLY " + relation + " IN ACCESS SHARE MODE"); }
        if (!ledgerExists(c, target.metadata())) throw failure("ADOPTED_UNIQUE_RECEIPT_CHANGED");
        try (PreparedStatement query = c.prepareStatement("SELECT receipt_sha256,receipt FROM " + relation
                + " WHERE pipeline_id=? AND subscription_id=?")) {
            query.setString(1, target.pipeline());
            query.setString(2, target.subscription());
            try (ResultSet row = query.executeQuery()) {
                if (!row.next()) throw failure("ADOPTED_UNIQUE_RECEIPT_CHANGED");
                String hash = row.getString(1);
                String body = Codec.readBounded(row.getCharacterStream(2), 16 * 1024, "GAP_VERIFICATION_RECORD_CHANGED", "GAP_VERIFICATION_RECORD_TOO_LARGE");
                if (!Codec.sha256(body).equals(hash) || row.next()) throw failure("ADOPTED_UNIQUE_RECEIPT_CHANGED");
                return Codec.decode(body, Receipt.class);
            }
        }
    }

    private static boolean ledgerExists(Connection c, String schema) throws SQLException {
        try (PreparedStatement query = c.prepareStatement("""
                SELECT r.relkind='r' AND r.relpersistence='p' AND NOT r.relrowsecurity AND NOT r.relispartition
                          AND NOT r.relhassubclass AND NOT r.relhasrules
                          AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_trigger WHERE tgrelid=r.oid)
                          AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_inherits WHERE inhrelid=r.oid)
                  FROM pg_catalog.pg_class r JOIN pg_catalog.pg_namespace n ON n.oid=r.relnamespace
                 WHERE n.nspname=? AND r.relname=?
                """)) {
            query.setString(1, schema);
            query.setString(2, NAME);
            try (ResultSet row = query.executeQuery()) {
                if (!row.next()) return false;
                if (!row.getBoolean(1)) throw failure("ADOPTED_UNIQUE_LEDGER_INVALID");
                return true;
            }
        }
    }

    private static String relation(Target target) { return PostgresqlTargetProtocol.quote(target.metadata()) + "." + PostgresqlTargetProtocol.quote(NAME); }
    private static IllegalStateException failure(String code) { return new IllegalStateException(code); }
}
