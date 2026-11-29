package io.github.rivomesh.cdc;

import io.github.rivomesh.Sql;
import io.github.rivomesh.TargetOwnership;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Reads the immutable native layout selection associated with a standalone migration. */
final class DmTargetLayoutCertificate {
    static final String TABLE = "rm_dm_layout_migration";
    record Sealed(int version, long databaseMagic, long journalEpoch, String journalIdentity,
                  DmTargetLayoutReview.BusinessObject business, DmTargetLayoutReview.NativeHead originalHead,
                  DmTargetLayoutReview.Plan plan) {
        long parkedEpoch() { return Math.addExact(journalEpoch, 1); }
    }
    record Marker(String phase, Sealed sealed) { }

    private DmTargetLayoutCertificate() { }

    static long databaseMagic(Connection connection) throws SQLException {
        try (var query = connection.createStatement()) {
            query.setQueryTimeout(5);
            try (var rows = query.executeQuery("SELECT DB_MAGIC FROM V$RLOG")) {
                if (!rows.next()) throw refusal("DATABASE_IDENTITY_UNAVAILABLE");
                long magic = rows.getLong(1);
                if (rows.wasNull() || magic == 0 || rows.next()) throw refusal("DATABASE_IDENTITY_UNAVAILABLE");
                return magic;
            }
        }
    }

    static Marker read(Connection connection, String namespace) throws SQLException {
        var catalog = DmTargetLayoutReview.catalog(connection, namespace, List.of(TABLE));
        if (catalog.isEmpty()) return null;
        if (!"TABLE".equals(catalog.get(TABLE).type())) throw refusal("CERTIFICATE_INVALID");
        try (var query = connection.createStatement()) {
            query.setQueryTimeout(5);
            query.setMaxRows(2);
            try (var rows = query.executeQuery("SELECT migration_phase,sealed_plan FROM " + name(namespace))) {
                if (!rows.next()) throw refusal("CERTIFICATE_INVALID");
                String phase = rows.getString(1);
                String encoded = rows.getString(2);
                if (rows.next() || !("PENDING".equals(phase) || "CURRENT".equals(phase)))
                    throw refusal("CERTIFICATE_INVALID");
                try {
                    byte[] bytes = Base64.getDecoder().decode(encoded);
                    var sealed = DmTargetLayoutExecution.parse(bytes);
                    if (!encoded.equals(encoded(sealed))) throw refusal("CERTIFICATE_INVALID");
                    return new Marker(phase, sealed);
                } catch (RuntimeException invalid) {
                    throw refusal("CERTIFICATE_INVALID");
                }
            }
        }
    }

    static Marker writerLayout(Connection connection, JdbcSink.Settings settings, Set<String> destinations) throws SQLException {
        // Only a positively visible marker can leave the ordinary legacy guard. Its full proof uses the authoritative dictionary.
        if (!DmTargetLayoutAdmission.markerVisible(connection, settings.metadataSchema, TABLE)) return null;
        var marker = read(connection, settings.metadataSchema);
        if (marker == null || !"CURRENT".equals(marker.phase())) throw refusal("CERTIFICATE_NOT_CURRENT");
        var scope = marker.sealed().plan().scope();
        if (!scope.pipelineId().equals(settings.pipelineId) || !scope.targetId().equals(settings.id)
                || !scope.metadataSchema().equals(settings.metadataSchema) || !destinations.equals(Set.of(scope.businessSchema()))
                || !scope.configurationSha256().equals(settings.fingerprint)
                || !marker.sealed().journalIdentity().equals(journalIdentity(settings.dmJournalDirectory, settings.dmJournalNamespace))
                || settings.generation != null && !marker.sealed().plan().cut().generation().equals(settings.generation))
            throw refusal("CERTIFICATE_SCOPE_MISMATCH");
        requireExactCurrent(connection, marker.sealed());
        return marker;
    }

    static void requireExactCurrent(Connection connection, Sealed sealed) throws SQLException {
        if (databaseMagic(connection) != sealed.databaseMagic()) throw refusal("DATABASE_IDENTITY_CHANGED");
        var scope = sealed.plan().scope();
        var objects = sealed.plan().objects();
        var business = sealed.business();
        var relation = DmTargetLayoutReview.catalog(connection, scope.businessSchema(), List.of(business.table()));
        if (!matches(relation, business.table(), business.id())) throw refusal("CERTIFICATE_BUSINESS_OBJECT_CHANGED");
        var receipt = DmTargetLayoutReview.catalog(connection, scope.metadataSchema(), DmTargetLayoutReview.RECEIPT_NAMES);
        var ownership = DmTargetLayoutReview.catalog(connection, scope.businessSchema(),
                List.of(TargetOwnership.TABLE, TargetOwnership.CURRENT_TABLE));
        if (receipt.keySet().stream().anyMatch(name -> name.startsWith("rm3_sink_"))
                || !matches(receipt, "rm_sink_job", objects.jobReceipt())
                || !matches(receipt, "rm_sink_table", objects.snapshotReceipt())
                || ownership.containsKey(TargetOwnership.TABLE)
                || !matches(ownership, TargetOwnership.CURRENT_TABLE, objects.ownership()))
            throw refusal("CERTIFICATE_OBJECTS_CHANGED");
        requireCurrentHead(connection, sealed);
    }

    private static void requireCurrentHead(Connection connection, Sealed sealed) throws SQLException {
        var scope = sealed.plan().scope();
        var cut = sealed.plan().cut();
        String job = Sql.pg(scope.metadataSchema()) + "." + Sql.pg("rm_sink_job");
        try (var query = connection.prepareStatement("SELECT epoch,stream_seq,transaction_id,transaction_hash FROM " + job
                + " WHERE pipeline_id=? AND subscription_id=? AND fingerprint=? AND generation=?")) {
            query.setString(1, scope.pipelineId()); query.setString(2, scope.targetId());
            query.setString(3, scope.configurationSha256()); query.setString(4, cut.generation());
            query.setQueryTimeout(5);
            try (var rows = query.executeQuery()) {
                if (!rows.next() || rows.getLong(1) < sealed.parkedEpoch() || rows.getLong(2) < cut.acknowledged()
                        || rows.getLong(2) == cut.acknowledged()
                        && (!sealed.originalHead().transactionId().equals(rows.getString(3))
                        || !sealed.originalHead().transactionHash().equals(rows.getString(4))) || rows.next())
                    throw refusal("CERTIFICATE_RECEIPT_CHANGED");
            }
        }
    }

    static void parkTarget(Connection connection, Sealed sealed) throws SQLException {
        var scope = sealed.plan().scope();
        var cut = sealed.plan().cut();
        var head = sealed.originalHead();
        String job = Sql.pg(scope.metadataSchema()) + "." + Sql.pg("rm3_sink_job");
        try (var update = connection.prepareStatement("UPDATE " + job + " SET epoch=?"
                + " WHERE pipeline_id=? AND subscription_id=? AND fingerprint=? AND generation=? AND epoch=?"
                + " AND stream_seq=? AND transaction_id=? AND transaction_hash=?")) {
            update.setLong(1, sealed.parkedEpoch()); update.setString(2, scope.pipelineId());
            update.setString(3, scope.targetId()); update.setString(4, scope.configurationSha256());
            update.setString(5, cut.generation()); update.setLong(6, head.epoch()); update.setLong(7, cut.acknowledged());
            update.setString(8, head.transactionId()); update.setString(9, head.transactionHash());
            update.setQueryTimeout(5);
            if (update.executeUpdate() != 1) throw refusal("NATIVE_TARGET_CUT_CHANGED");
        }
    }

    static void reserve(Connection connection, Sealed sealed) throws SQLException {
        String encoded = encoded(sealed);
        if (encoded.length() > 4096) throw refusal("CERTIFICATE_INVALID");
        // CTAS publishes the single immutable intent row in the same durable native DDL as its relation.
        try (var sql = connection.createStatement()) {
            sql.setQueryTimeout(5);
            sql.execute("CREATE TABLE " + name(sealed.plan().scope().metadataSchema())
                    + " AS SELECT CAST('PENDING' AS VARCHAR(8)) AS migration_phase, CAST('" + encoded
                    + "' AS VARCHAR(4096)) AS sealed_plan FROM DUAL");
        }
        requireMarker(connection, sealed, "PENDING");
    }

    static void certify(Connection connection, Sealed sealed) throws SQLException {
        String schema = sealed.plan().scope().metadataSchema();
        try (var query = connection.prepareStatement("UPDATE " + name(schema)
                + " SET migration_phase='CURRENT' WHERE migration_phase='PENDING' AND sealed_plan=?")) {
            query.setString(1, encoded(sealed));
            query.setQueryTimeout(5);
            if (query.executeUpdate() != 1) throw refusal("CERTIFICATE_CHANGED");
        }
        requireMarker(connection, sealed, "CURRENT");
    }

    private static void requireMarker(Connection connection, Sealed sealed, String phase) throws SQLException {
        if (!Objects.equals(new Marker(phase, sealed), read(connection, sealed.plan().scope().metadataSchema())))
            throw refusal("CERTIFICATE_CHANGED");
    }

    private static boolean matches(Map<String, DmTargetLayoutReview.NativeObject> objects, String name, long id) {
        var object = objects.get(name);
        return object != null && "TABLE".equals(object.type()) && object.id() == id;
    }

    static String journalIdentity(java.nio.file.Path directory, String namespace) {
        if (directory == null || namespace == null) throw refusal("JOURNAL_SCOPE_MISMATCH");
        try {
            return Codec.sha256(Codec.encode(List.of(directory.toRealPath().toString(), namespace)));
        } catch (java.io.IOException unavailable) {
            throw refusal("JOURNAL_SCOPE_MISMATCH");
        }
    }

    private static String name(String namespace) { return Sql.pg(namespace) + "." + Sql.pg(TABLE); }

    private static String encoded(Sealed sealed) {
        return Base64.getEncoder().encodeToString(Codec.encode(sealed).getBytes(StandardCharsets.UTF_8));
    }

    private static IllegalStateException refusal(String reason) {
        return new IllegalStateException("DM_TARGET_MIGRATION_" + reason);
    }
}
