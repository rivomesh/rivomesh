package io.github.rivomesh.cdc;

import io.github.rivomesh.PgCatalogReceiptLayout;
import io.github.rivomesh.PostgresRelationCatalog;
import io.github.rivomesh.PostgresqlTargetProtocol;
import io.github.rivomesh.api.JdbcAdoptedUnique;
import io.github.rivomesh.api.JdbcAdoptionReceipts;
import io.github.rivomesh.api.JdbcCrossDatabaseRoutes;
import io.github.rivomesh.api.JdbcHashPartitions;
import io.github.rivomesh.api.JdbcReaderAdmission;
import io.github.rivomesh.api.JdbcReceiptFingerprints;
import io.github.rivomesh.api.JdbcReceiptLayout;
import io.github.rivomesh.api.JdbcTargetMaintenance;
import io.github.rivomesh.api.JdbcWriterAdministration;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/** Physical evidence for the small, explicitly supported PostgreSQL restoration profile. */
public final class PostgresTargetMaintenance implements JdbcTargetMaintenance {
    public static final PostgresTargetMaintenance INSTANCE = new PostgresTargetMaintenance();

    /** Canonical read-back projection for exact PostgreSQL clock and interval comparisons. */
    public static String comparisonProjection(TableSchema.Column column, String identifier) {
        if (column.type != TableSchema.Type.TIME) return null;
        return "CAST(CAST(EXTRACT(EPOCH FROM " + identifier + ") AS NUMERIC(20,6))*1000000 AS NUMERIC(20,0))";
    }

    private static final JdbcReceiptLayout RECEIPT_LAYOUT = new PgCatalogReceiptLayout(false, true);

    private PostgresTargetMaintenance() {}

    @Override
    public JdbcReceiptFingerprints receiptFingerprints() { return PostgresReceiptFingerprints.INSTANCE; }

    @Override
    public JdbcReceiptLayout receiptLayout() { return RECEIPT_LAYOUT; }

    @Override
    public CutReceipts cutReceipts() { return PostgresCutReceipts.INSTANCE; }

    @Override
    public JdbcCrossDatabaseRoutes crossDatabaseRoutes() { return PostgresCrossDatabaseRoutes.INSTANCE; }

    static int execute(Connection connection, String query, Object... arguments) throws SQLException {
        try (var sql = connection.prepareStatement(query)) {
            for (int index = 0; index < arguments.length; index++) sql.setObject(index + 1, arguments[index]);
            return sql.executeUpdate();
        }
    }

    @Override
    public String adoptionPlanProfile() { return "MYSQL84_POSTGRESQL17_UNCLAIMED_SINGLE_TABLE"; }

    @Override
    public JdbcAdoptionReceipts adoptionReceipts() { return PostgresAdoptionReceipts.INSTANCE; }

    @Override
    public JdbcAdoptedUnique adoptedUnique() { return PostgresAdoptedUnique.INSTANCE; }

    @Override
    public JdbcReaderAdmission readerAdmission() { return PostgresRekeyAdmission.INSTANCE; }

    @Override
    public JdbcWriterAdministration writers() { return PostgresWriterAdministration.INSTANCE; }

    @Override
    public String observeOrdinaryIndex(Connection c, String schema, TableSchema table, String physicalName,
                                       String ordinaryIndex, List<String> columns, String constraint,
                                       boolean restored) throws Exception {
        List<String> identity = serverIdentity(c);
        String indexOid;
        String indexSql = """
                SELECT r.oid::text,pg_relation_filenode(r.oid)::text,k.oid::text,pg_relation_filenode(k.oid)::text,
                       i.indnkeyatts,i.indnatts,
                       am.amname='btree' AND NOT i.indisunique AND i.indisvalid AND i.indisready AND i.indislive
                       AND i.indpred IS NULL AND i.indexprs IS NULL,
                       EXISTS(SELECT 1 FROM pg_class proposed WHERE proposed.relnamespace=n.oid AND proposed.relname=?)
                       OR EXISTS(SELECT 1 FROM pg_constraint proposed WHERE proposed.conrelid=r.oid AND proposed.conname=?)
                  FROM pg_class r JOIN pg_namespace n ON n.oid=r.relnamespace
                  JOIN pg_index i ON i.indrelid=r.oid
                  JOIN pg_class k ON k.oid=i.indexrelid
                  JOIN pg_am am ON am.oid=k.relam
                 WHERE n.nspname=? AND r.relname=? AND k.relnamespace=n.oid AND k.relname=?
                """;
        try (PreparedStatement sql = c.prepareStatement(indexSql)) {
            sql.setString(1, constraint);
            sql.setString(2, constraint);
            sql.setString(3, schema);
            sql.setString(4, physicalName);
            sql.setString(5, ordinaryIndex);
            try (ResultSet r = sql.executeQuery()) {
                if (!r.next() || r.getInt(5) != columns.size() || r.getInt(5) != r.getInt(6) || !r.getBoolean(7)) {
                    throw new IllegalStateException("UNIQUE_RESTORE_ORDINARY_INDEX_CHANGED");
                }
                if (r.getBoolean(8) != restored) throw new IllegalStateException(restored
                        ? "UNIQUE_RESTORE_NATIVE_CONSTRAINT_CHANGED" : "UNIQUE_RESTORE_NAME_IN_USE");
                indexOid = r.getString(3);
                for (int i = 1; i <= 4; i++) identity.add(r.getString(i));
            }
        }
        // PostgreSQL's indkey, indclass, indcollation and indoption vectors use zero-based subscripts.
        String columnsSql = """
                SELECT a.attname,t.typname,tn.nspname,a.attgenerated='',a.attidentity='',
                       coll.collname,cn.nspname,coll.collisdeterministic,
                       op.opcdefault,onsp.nspname,i.indoption[k]=0,i.indcollation[k]=a.attcollation,a.attcollation::text
                  FROM pg_index i
                  CROSS JOIN LATERAL generate_series(0,i.indnkeyatts-1) AS key_position(k)
                  JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=i.indkey[k] AND NOT a.attisdropped
                  JOIN pg_type t ON t.oid=a.atttypid
                  JOIN pg_namespace tn ON tn.oid=t.typnamespace
                  LEFT JOIN pg_collation coll ON coll.oid=a.attcollation
                  LEFT JOIN pg_namespace cn ON cn.oid=coll.collnamespace
                  JOIN pg_opclass op ON op.oid=i.indclass[k]
                  JOIN pg_namespace onsp ON onsp.oid=op.opcnamespace
                 WHERE i.indexrelid=?::oid ORDER BY k
                """;
        try (PreparedStatement sql = c.prepareStatement(columnsSql)) {
            sql.setString(1, indexOid);
            try (ResultSet r = sql.executeQuery()) {
                for (String name : columns) {
                    if (!r.next() || !name.equals(r.getString(1)) || !r.getBoolean(9)
                            || !"pg_catalog".equals(r.getString(10)) || !r.getBoolean(11) || !r.getBoolean(12)) {
                        throw new IllegalStateException("UNIQUE_RESTORE_ORDINARY_INDEX_CHANGED");
                    }
                    TableSchema.Column source = table.columns.get(table.column(name));
                    if (source.generationKind != null || !r.getBoolean(4) || !r.getBoolean(5)
                            || !"pg_catalog".equals(r.getString(3))) {
                        throw new IllegalStateException("UNIQUE_RESTORE_KEY_TYPE_UNSUPPORTED");
                    }
                    if (source.type == TableSchema.Type.INT64) {
                        if (!"int8".equals(r.getString(2)) || !"0".equals(r.getString(13))) {
                            throw new IllegalStateException("UNIQUE_RESTORE_KEY_TYPE_UNSUPPORTED");
                        }
                    } else if (source.type == TableSchema.Type.STRING && source.sourceType != null
                            && source.sourceType.startsWith("varchar(")) {
                        if (!"utf8mb4".equals(source.charset) || !"utf8mb4_0900_bin".equals(source.collation)
                                || !List.of("varchar", "text").contains(r.getString(2))
                                || !"C".equals(r.getString(6)) || !"pg_catalog".equals(r.getString(7)) || !r.getBoolean(8)) {
                            throw new IllegalStateException("UNIQUE_RESTORE_COLLATION_UNSUPPORTED");
                        }
                    } else {
                        throw new IllegalStateException("UNIQUE_RESTORE_KEY_TYPE_UNSUPPORTED");
                    }
                    identity.add(name);
                    identity.add(r.getString(2));
                    identity.add(r.getString(13));
                }
                if (r.next()) throw new IllegalStateException("UNIQUE_RESTORE_ORDINARY_INDEX_CHANGED");
            }
        }
        return Codec.sha256(Codec.encode(identity));
    }

    private static List<String> serverIdentity(Connection c) throws Exception {
        try (Statement sql = c.createStatement(); ResultSet r = sql.executeQuery("""
                SELECT current_setting('server_version_num')::int,current_setting('server_encoding'),
                       pg_is_in_recovery(),(SELECT system_identifier::text FROM pg_control_system()),
                       (SELECT oid::text FROM pg_database WHERE datname=current_database()),
                       substring(pg_walfile_name(pg_current_wal_insert_lsn()),1,8)
                """)) {
            if (!r.next() || r.getInt(1) / 10000 != 17 || !"UTF8".equals(r.getString(2)) || r.getBoolean(3)) {
                throw new IllegalStateException("UNIQUE_RESTORE_TARGET_PROFILE_UNSUPPORTED");
            }
            return new ArrayList<>(List.of(r.getString(4), r.getString(5), r.getString(6)));
        }
    }

    @Override
    public void requireSafeDdlSession(Connection c, String operation) throws Exception {
        try (Statement sql = c.createStatement()) {
            sql.execute("SET LOCAL synchronous_commit TO on");
            try (ResultSet rows = sql.executeQuery("SELECT current_setting('fsync')")) {
                if (!rows.next() || !"on".equals(rows.getString(1))) {
                    throw new IllegalStateException(operation + "_TARGET_DURABILITY_UNSAFE");
                }
            }
            sql.execute("LOCK TABLE pg_catalog.pg_event_trigger IN SHARE MODE");
            try (ResultSet rows = sql.executeQuery("SELECT 1 FROM pg_catalog.pg_event_trigger WHERE evtenabled<>'D' LIMIT 1")) {
                if (rows.next()) throw new IllegalStateException(operation + "_TARGET_EVENT_TRIGGER_PRESENT");
            }
        }
    }

    @Override
    public String restoredConstraint(Connection c, String schema, String table, String name,
                                     List<String> columns) throws Exception {
        List<String> identity = serverIdentity(c);
        try (PreparedStatement sql = c.prepareStatement("""
                SELECT t.oid::text,cn.oid::text,i.indexrelid::text,
                       pg_relation_filenode(t.oid)::text, pg_relation_filenode(i.indexrelid)::text,
                       array(SELECT a.attname::text
                               FROM unnest(cn.conkey) WITH ORDINALITY AS key_position(attnum,position)
                               JOIN pg_attribute a ON a.attrelid=t.oid AND a.attnum=key_position.attnum
                              ORDER BY key_position.position),
                       array(SELECT i.indcollation[k]::text
                               FROM generate_series(0,i.indnkeyatts-1) AS key_position(k)
                              ORDER BY k),
                       array(SELECT i.indclass[k]::text
                               FROM generate_series(0,i.indnkeyatts-1) AS key_position(k)
                              ORDER BY k)
                  FROM pg_class t JOIN pg_namespace n ON n.oid=t.relnamespace
                  JOIN pg_constraint cn ON cn.conrelid=t.oid AND cn.connamespace=n.oid
                  JOIN pg_index i ON i.indexrelid=cn.conindid AND i.indrelid=t.oid
                  JOIN pg_class idx ON idx.oid=i.indexrelid AND idx.relnamespace=n.oid
                  JOIN pg_am am ON am.oid=idx.relam
                 WHERE n.nspname=? AND t.relname=? AND cn.conname=? AND idx.relname=cn.conname
                   AND t.relkind='r' AND t.relpersistence='p' AND NOT t.relispartition
                   AND cn.contype='u' AND cn.convalidated AND NOT cn.condeferrable AND NOT cn.condeferred
                   AND am.amname='btree' AND i.indisunique AND NOT i.indisprimary AND NOT i.indisexclusion
                   AND NOT i.indnullsnotdistinct AND i.indimmediate AND i.indisvalid AND i.indisready AND i.indislive
                   AND i.indnkeyatts=i.indnatts AND i.indpred IS NULL AND i.indexprs IS NULL
                   AND NOT EXISTS(SELECT 1 FROM generate_series(0,i.indnkeyatts-1) AS key_position(k)
                                  JOIN pg_attribute a ON a.attrelid=t.oid AND a.attnum=i.indkey[k]
                                  JOIN pg_opclass op ON op.oid=i.indclass[k]
                                  JOIN pg_namespace ns ON ns.oid=op.opcnamespace
                                  WHERE NOT op.opcdefault OR ns.nspname<>'pg_catalog'
                                     OR i.indoption[k]<>0 OR i.indcollation[k]<>a.attcollation)
                """)) {
            sql.setString(1, schema);
            sql.setString(2, table);
            sql.setString(3, name);
            try (ResultSet r = sql.executeQuery()) {
                if (!r.next() || !columns.equals(Arrays.asList((String[])r.getArray(6).getArray()))) {
                    throw new IllegalStateException("UNIQUE_RESTORE_NATIVE_CONSTRAINT_CHANGED");
                }
                for (int i = 1; i <= 5; i++) identity.add(r.getString(i));
                identity.addAll(columns);
                identity.addAll(Arrays.asList((String[])r.getArray(7).getArray()));
                identity.addAll(Arrays.asList((String[])r.getArray(8).getArray()));
            }
        }
        return Codec.sha256(Codec.encode(identity));
    }

    @Override public OfflinePlanArguments offlinePlanArguments() { return PostgresOfflinePlanArguments.INSTANCE; }

    @Override public ManagedRekeyProfile managedRekeyProfile() { return PostgresManagedRekeyProfile.INSTANCE; }

    @Override public JdbcHashPartitions hashPartitions() { return PostgresHashPartitionStore.INSTANCE; }

    @Override public io.github.rivomesh.api.JdbcRouteMaintenance routes() { return PostgresRouteMaintenance.INSTANCE; }

    @Override public UniqueRestorationReceipts uniqueRestorationReceipts(String metadata) {
        return new PostgresUniqueRestoreLedger(metadata);
    }

    @Override
    public void installUniqueConstraint(Connection connection, String schema, String table, String constraint,
                                        List<String> columns) throws SQLException {
        var keys = columns.stream().map(PostgresqlTargetProtocol::quote).toList();
        try (var sql = connection.createStatement()) {
            sql.execute("ALTER TABLE ONLY " + qualified(schema, table) + " ADD CONSTRAINT "
                    + PostgresqlTargetProtocol.quote(constraint)
                    + " UNIQUE NULLS DISTINCT (" + String.join(",", keys) + ") NOT DEFERRABLE");
        }
    }

    private static String qualified(String schema, String table) {
        return PostgresqlTargetProtocol.quote(schema) + "." + PostgresqlTargetProtocol.quote(table);
    }

    @Override
    public void lockRelation(Connection connection, Relation relation, RelationLock mode) throws SQLException {
        try (var sql = connection.createStatement()) {
            sql.execute("LOCK TABLE ONLY " + qualified(relation.schema(), relation.name())
                    + " IN " + mode.name().replace('_', ' ') + " MODE");
        }
    }

    @Override
    public void lockAndVerifyPlainRelation(Connection connection, Relation relation) throws SQLException {
        try (var sql = connection.createStatement()) {
            sql.execute("LOCK TABLE " + qualified(relation.schema(), relation.name()) + " IN SHARE ROW EXCLUSIVE MODE");
        }
        verifyForeignKeyScope(connection, verifyPlainRelation(connection, relation), Set.of());
    }

    @Override
    public String verifyPlainRelation(Connection connection, Relation relation) throws SQLException {
        return PostgresRelationCatalog.verifyRelation(connection, relation.schema(), relation.name(), false);
    }

    @Override
    public List<List<String>> verifyForeignKeyScope(Connection connection, String relationOid,
                                                    Set<String> reviewedRelationOids) throws SQLException {
        return PostgresRelationCatalog.foreignKeys(connection, relationOid, reviewedRelationOids);
    }

    @Override
    public List<ForeignKey> foreignKeys(Connection connection, Relation relation) throws SQLException {
        String sql="""
                SELECT f.confupdtype,f.confdeltype,nc.nspname,child.relname,np.nspname,parent.relname
                FROM pg_catalog.pg_constraint f
                JOIN pg_catalog.pg_class child ON child.oid=f.conrelid
                JOIN pg_catalog.pg_namespace nc ON nc.oid=child.relnamespace
                JOIN pg_catalog.pg_class parent ON parent.oid=f.confrelid
                JOIN pg_catalog.pg_namespace np ON np.oid=parent.relnamespace
                WHERE f.contype='f' AND (f.conrelid=to_regclass(?) OR f.confrelid=to_regclass(?))
                """;
        String name = qualified(relation.schema(), relation.name());
        var keys = new ArrayList<ForeignKey>();
        try (var query = connection.prepareStatement(sql)) {
            query.setString(1, name);
            query.setString(2, name);
            try (var rows = query.executeQuery()) {
                while (rows.next()) keys.add(new ForeignKey(referentialAction(rows.getString(1)), referentialAction(rows.getString(2)),
                        new Relation(rows.getString(3), rows.getString(4)), new Relation(rows.getString(5), rows.getString(6))));
            }
        }
        return keys;
    }

    private static ReferentialAction referentialAction(String code) {
        return switch (code) {
            case "a" -> ReferentialAction.NO_ACTION;
            case "r" -> ReferentialAction.RESTRICT;
            case "c" -> ReferentialAction.CASCADE;
            case "n" -> ReferentialAction.SET_NULL;
            case "d" -> ReferentialAction.SET_DEFAULT;
            case null, default -> ReferentialAction.UNKNOWN;
        };
    }

    private static final TruncateProfile TRUNCATE = new TruncateProfile(Change.POSTGRESQL_TRUNCATE_APPROVAL,
            PostgresTruncateProof.SOURCE_RESTART_IDENTITY, PostgresTruncateApproval.PREFIX);

    @Override public TruncateProfile truncateProfile() { return TRUNCATE; }

    @Override public void beginTruncateSession(Connection connection) throws Exception {
        PostgresTruncateApproval.openSession(connection);
    }

    @Override
    public String truncateProof(Connection connection, String oid, Set<String> reviewedOids, String snapshot,
                                long sequence, String transactionId, String transactionHash,
                                boolean sourceRestartsIdentity) throws SQLException {
        if (sourceRestartsIdentity) checkPostgresTruncateSequenceOwnership(connection, oid);
        var foreignKeys = verifyForeignKeyScope(connection, oid, reviewedOids);
        try (var statement = connection.prepareStatement("""
                SELECT pg_relation_filenode(r.oid)::text,d.oid::text
                FROM pg_class r CROSS JOIN pg_database d
                WHERE d.datname=current_database() AND r.oid=?::oid AND r.relkind='r' AND r.relpersistence='p'
                """)) {
            statement.setString(1, oid);
            try (var rows = statement.executeQuery()) {
                if (!rows.next() || rows.getString(1) == null)
                    throw new IllegalStateException("POSTGRESQL_TRUNCATE_TARGET_CUT_CHANGED");
                var proof = new ArrayList<Object>(Arrays.asList(oid, rows.getString(1), rows.getString(2),
                        snapshot, sequence, transactionId, transactionHash));
                if (!foreignKeys.isEmpty()) proof.add(foreignKeys);
                return Codec.sha256(Codec.encode(proof));
            }
        }
    }

    private static void checkPostgresTruncateSequenceOwnership(Connection c,String tableOid)throws SQLException{
        String sql="""
                SELECT 1 FROM pg_catalog.pg_depend d
                JOIN pg_catalog.pg_class sequence ON sequence.oid=d.objid AND sequence.relkind='S'
                WHERE d.classid='pg_class'::regclass AND d.refclassid='pg_class'::regclass
                  AND d.refobjid=?::oid AND d.refobjsubid>0 AND d.deptype IN ('a','i')
                LIMIT 1
                """;
        try(var query=c.prepareStatement(sql)){
            query.setString(1,tableOid);
            try(var rows=query.executeQuery()){
                if(rows.next())throw new IllegalStateException("POSTGRESQL_TRUNCATE_TARGET_OWNED_SEQUENCE_REQUIRES_PLAN");
            }
        }
    }

    @Override
    public void truncate(Connection connection, List<Relation> relations) throws SQLException {
        String tables = relations.stream().map(table -> "ONLY " + qualified(table.schema(), table.name()))
                .collect(Collectors.joining(", "));
        try (var statement = connection.createStatement()) {
            statement.execute("TRUNCATE TABLE " + tables + " CONTINUE IDENTITY RESTRICT");
        }
    }

    @Override public AdoptionView openAdoptionView(Connection connection, AdoptionSettings settings, Runnable deadline)
            throws SQLException {
        return new PostgresNativeAdoptionView(connection, settings, deadline);
    }

    @Override public void verifyAdoptedTextIndex(Connection connection, String schema, TableSchema table, String column,
                                                 String indexName) throws SQLException {
        PostgresAdoptionCatalog.verifyTextIndex(connection, schema, table, column, indexName);
    }

    @Override public void requireReleasedWriter(Connection connection, String metadata) throws SQLException {
        receiptLayout().requireReleasedWriter(connection, metadata);
    }

    @Override public String witnessName() { return PostgresTargetWriteWitness.TRIGGER; }

    @Override
    public void installWitness(Connection connection, String metadata, String controlTable, String schema, String table,
                               String pipeline, String subscription) throws SQLException {
        PostgresTargetWriteWitness.install(connection, metadata, controlTable, schema, table, pipeline, subscription);
    }

    @Override
    public String inspectWitness(Connection connection, String metadata, String schema, String table,
                                 String role) throws SQLException {
        return PostgresTargetWriteWitness.inspect(connection, metadata, schema, table, role);
    }

    @Override
    public void removeWitness(Connection connection, String metadata, String schema, String table) throws SQLException {
        PostgresTargetWriteWitness.remove(connection, metadata, schema, table);
    }
}
