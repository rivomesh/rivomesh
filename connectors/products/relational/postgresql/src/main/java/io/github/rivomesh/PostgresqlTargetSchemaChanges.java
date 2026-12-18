package io.github.rivomesh;

import io.github.rivomesh.api.JdbcTargetMaintenance.Relation;
import io.github.rivomesh.api.JdbcTargetSchemaChanges;
import io.github.rivomesh.cdc.Codec;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

final class PostgresqlTargetSchemaChanges implements JdbcTargetSchemaChanges {
    static final PostgresqlTargetSchemaChanges INSTANCE = new PostgresqlTargetSchemaChanges();

    private static final ReviewPolicy LEGACY_REVIEW = new ReviewPolicy("MYSQL_DDL_TARGET_SCOPE_INVALID",
            "MYSQL_DDL_TARGET_CUT_CHANGED", "MYSQL_DDL_SNAPSHOT_INCOMPLETE", "MYSQL_DDL_INDEX_REQUIRES_PLAN",
            "MYSQL_DDL_TARGET_INDEX_EXISTS", "MYSQL_DDL_TARGET_RELATION_REQUIRED", Set.of("CREATE", "DOWNGRADE_UNIQUE"));

    private PostgresqlTargetSchemaChanges() {}

    @Override public ReviewPolicy reviewPolicy() { return LEGACY_REVIEW; }

    private static String q(String value) {
        return PostgresqlTargetProtocol.quote(value);
    }

    private static String qualified(Relation relation) {
        return q(relation.schema()) + "." + q(relation.name());
    }

    @Override public RecoveryConnection recoveryConnection(RecoveryBudget budget) {
        return new RecoveryConnection("org.postgresql.Driver", switch (budget) {
            case STANDARD -> Map.of();
            case BOUNDED -> Map.of("connectTimeout", "5", "socketTimeout", "15");
        });
    }

    @Override public void beginRecovery(Connection connection, RecoveryRole role) throws SQLException {
        connection.setAutoCommit(false);
        try (var statement = connection.createStatement()) {
            statement.execute("SET LOCAL search_path TO pg_catalog");
            statement.execute("SET LOCAL row_security TO off");
            statement.execute("SET LOCAL statement_timeout TO '30s'");
            statement.execute("SET LOCAL idle_in_transaction_session_timeout TO '"
                    + (role == RecoveryRole.COORDINATOR ? 120 : 30) + "s'");
            statement.execute("SET LOCAL lock_timeout TO '2s'");
        }
    }

    @Override public boolean recoveryReceiptExists(Connection connection, Relation receipt) throws SQLException {
        return relationExists(connection, receipt, false);
    }

    @Override public RelationWitness relationWitness(Connection connection, Relation relation, WitnessScope scope,
                                                     String rejection) throws SQLException {
        String sql = switch (scope) {
            case STORAGE -> """
                    SELECT oid::text,pg_relation_filenode(oid)::text,NULL,NULL
                    FROM pg_class WHERE oid=to_regclass(?) AND relkind='r' AND relpersistence='p'
                    """;
            case SPLIT_STORAGE -> """
                    SELECT oid::text,pg_relation_filenode(oid)::text,
                           (SELECT system_identifier::text FROM pg_control_system()),
                           (SELECT oid::text FROM pg_database WHERE datname=current_database())
                    FROM pg_class WHERE oid=to_regclass(?) AND relkind='r' AND relpersistence='p'
                    """;
            case UNPARTITIONED -> """
                    SELECT oid::text,NULL,(SELECT system_identifier::text FROM pg_control_system()),
                           (SELECT oid::text FROM pg_database WHERE datname=current_database())
                    FROM pg_class WHERE oid=to_regclass(?) AND relkind='r' AND relpersistence='p' AND NOT relispartition
                    """;
        };
        try (var query = connection.prepareStatement(sql)) {
            query.setString(1, qualified(relation));
            try (var row = query.executeQuery()) {
                if (!row.next() || scope != WitnessScope.UNPARTITIONED && row.getString(2) == null)
                    throw new IllegalStateException(rejection);
                return new RelationWitness(row.getString(1), row.getString(2), row.getString(3), row.getString(4));
            }
        }
    }

    @Override public boolean relationExists(Connection connection, Relation relation) throws SQLException {
        return relationExists(connection, relation, true);
    }

    private static boolean relationExists(Connection connection, Relation relation, boolean noResult) throws SQLException {
        try (var query = connection.prepareStatement("SELECT to_regclass(?) IS NOT NULL")) {
            query.setString(1, qualified(relation));
            try (var rows = query.executeQuery()) {
                return rows.next() ? rows.getBoolean(1) : noResult;
            }
        }
    }

    @Override public boolean columnNullable(Connection connection, Relation relation, String column, String rejection)
            throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT attnotnull FROM pg_attribute WHERE attrelid=to_regclass(?) AND attname=?
                AND attnum>0 AND NOT attisdropped AND attgenerated='' AND attidentity=''
                """)) {
            query.setString(1, qualified(relation));
            query.setString(2, column);
            try (var row = query.executeQuery()) {
                if (!row.next()) throw new IllegalStateException(rejection);
                return !row.getBoolean(1);
            }
        }
    }

    @Override public String comment(Connection connection, Relation relation, String column, String rejection)
            throws SQLException {
        String sql = column == null
                ? "SELECT obj_description(to_regclass(?),'pg_class')"
                : "SELECT col_description(attrelid,attnum) FROM pg_attribute WHERE attrelid=to_regclass(?) AND attname=? AND NOT attisdropped";
        try (var query = connection.prepareStatement(sql)) {
            query.setString(1, qualified(relation));
            if (column != null) query.setString(2, column);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw new IllegalStateException(rejection);
                return rows.getString(1);
            }
        }
    }

    @Override public boolean tableHasRows(Connection connection, Relation relation, String rejection) throws SQLException {
        try (var statement = connection.createStatement();
             var rows = statement.executeQuery("SELECT EXISTS (SELECT 1 FROM ONLY " + qualified(relation) + ")")) {
            if (!rows.next()) throw new IllegalStateException(rejection);
            return rows.getBoolean(1);
        }
    }

    @Override public void requireUniqueConstraintRemoved(Connection connection, Relation relation, String constraint,
                                                         String column, String rejection) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid=to_regclass(?) AND conname=?),
                       EXISTS(SELECT 1 FROM pg_index i JOIN pg_attribute a
                                ON a.attrelid=i.indrelid AND a.attnum=i.indkey[0]
                              WHERE i.indrelid=to_regclass(?) AND i.indisunique
                                AND i.indnkeyatts=1 AND a.attname=?)
                """)) {
            String table = qualified(relation);
            query.setString(1, table);
            query.setString(2, constraint);
            query.setString(3, table);
            query.setString(4, column);
            try (var row = query.executeQuery()) {
                if (!row.next() || row.getBoolean(1) || row.getBoolean(2)) throw new IllegalStateException(rejection);
            }
        }
    }

    @Override public void verifyColumnAddition(Connection connection, Relation relation, String column, boolean nullable,
                                               String comment, Long defaultInteger, String rejection) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT a.attnotnull, a.attgenerated='' AND a.attidentity='',
                       col_description(a.attrelid,a.attnum), pg_get_expr(d.adbin,d.adrelid)
                FROM pg_attribute a
                LEFT JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum
                WHERE a.attrelid=to_regclass(?) AND a.attname=? AND NOT a.attisdropped
                """)) {
            query.setString(1, qualified(relation));
            query.setString(2, column);
            try (var row = query.executeQuery()) {
                if (!row.next() || row.getBoolean(1) == nullable || !row.getBoolean(2)
                        || !Objects.equals(comment, row.getString(3)) || !integerDefaultMatches(defaultInteger, row.getString(4)))
                    throw new IllegalStateException(rejection);
            }
        }
    }

    @Override public String integerDefault(Connection connection, Relation relation, String column, String rejection)
            throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT pg_get_expr(d.adbin,d.adrelid)
                FROM pg_attribute a LEFT JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum
                WHERE a.attrelid=to_regclass(?) AND a.attname=? AND a.attnum>0 AND NOT a.attisdropped
                  AND a.attgenerated='' AND a.attidentity='' AND a.atttypid IN (20,21,23)
                """)) {
            query.setString(1, qualified(relation));
            query.setString(2, column);
            try (var row = query.executeQuery()) {
                if (!row.next()) throw new IllegalStateException(rejection);
                return row.getString(1);
            }
        }
    }

    @Override public boolean integerDefaultMatches(Long value, String expression) {
        if (value == null || expression == null) return value == null && expression == null;
        String expected = value.toString();
        return expression.equals(expected) || expression.equals("(" + expected + ")::bigint")
                || expression.equals("'" + expected + "'::bigint") || expression.equals("'" + expected + "'::integer")
                || expression.equals("'" + expected + "'::smallint") || expression.equals("(" + expected + ")");
    }

    @Override public String varcharEvidence(Connection connection, Relation relation, String column, long width,
                                            String expectedComment, String rejection) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT a.atttypmod,col_description(a.attrelid,a.attnum),
                       a.attnum,a.attcollation::text,pg_get_expr(d.adbin,d.adrelid)
                FROM pg_attribute a LEFT JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum
                WHERE a.attrelid=to_regclass(?) AND a.attname=? AND a.attnum>0 AND NOT a.attisdropped
                  AND a.attgenerated='' AND a.attidentity='' AND a.atttypid=1043
                """)) {
            query.setString(1, qualified(relation));
            query.setString(2, column);
            try (var row = query.executeQuery()) {
                if (!row.next() || row.getInt(1) != width + 4
                        || expectedComment != null && !expectedComment.equals(row.getString(2)))
                    throw new IllegalStateException(rejection);
                return Codec.sha256(Codec.encode(Arrays.asList(row.getInt(1), row.getString(2), row.getInt(3),
                        row.getString(4), row.getString(5))));
            }
        }
    }

    @Override public String columnDropEvidence(Connection connection, Relation relation, String column, String rejection)
            throws SQLException {
        String oid = PostgresRelationCatalog.verifyRelation(connection, relation.schema(), relation.name(), false);
        PostgresRelationCatalog.foreignKeys(connection, oid, Set.of());
        try (var query = connection.prepareStatement("""
                SELECT a.attnum,a.atttypid::text,a.atttypmod,a.attnotnull,a.attcollation::text,
                       pg_get_expr(d.adbin,d.adrelid),col_description(a.attrelid,a.attnum),
                       EXISTS(SELECT 1 FROM pg_catalog.pg_depend dep
                              WHERE dep.refclassid='pg_catalog.pg_class'::regclass AND dep.refobjid=a.attrelid
                                AND dep.refobjsubid=a.attnum
                                AND NOT (dep.classid='pg_catalog.pg_attrdef'::regclass AND dep.objid=coalesce(d.oid,0::oid)))
                FROM pg_catalog.pg_attribute a
                LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum
                WHERE a.attrelid=?::oid AND a.attname=? AND a.attnum>0 AND NOT a.attisdropped
                  AND a.attgenerated='' AND a.attidentity='' AND a.attacl IS NULL
                """)) {
            query.setString(1, oid);
            query.setString(2, column);
            try (var row = query.executeQuery()) {
                // RESTRICT still removes indexes and constraints owned by the same table.
                if (!row.next() || row.getBoolean(8)) throw new IllegalStateException(rejection);
                return Codec.sha256(Codec.encode(Arrays.asList(row.getInt(1), row.getString(2), row.getInt(3),
                        row.getBoolean(4), row.getString(5), row.getString(6), row.getString(7))));
            }
        }
    }

    @Override public String verifyOrdinaryIndex(Connection connection, Relation relation, String index,
                                                 List<String> columns, boolean unique, boolean present,
                                                 String nameConflict, String changed) throws SQLException {
        return verifyIndex(connection,relation,index,columns,unique,present,nameConflict,changed,null);
    }

    @Override public void verifyZeroFilteredIndex(Connection db, Relation table, ZeroFilteredIndex index,
                                                   boolean present, String rejection) throws SQLException {
        try (var query=db.prepareStatement("""
                SELECT atttypid IN (20,21,23,1700) FROM pg_catalog.pg_attribute
                WHERE attrelid=to_regclass(?) AND attname=? AND attnum>0 AND NOT attisdropped
                """)) {
            query.setString(1,qualified(table));
            query.setString(2,index.flag());
            try (var result=query.executeQuery()) {
                if (!result.next() || !result.getBoolean(1)) throw new IllegalStateException(rejection);
            }
        }
        verifyIndex(db,table,index.name(),index.columns(),false,present,rejection,rejection,index.flag());
    }

    @Override public void verifyBinaryCheck(Connection db, Relation table, String name, String column,
                                            boolean present, String rejection) throws SQLException {
        try (var statement=db.prepareStatement("""
                SELECT contype='c' AND convalidated AND conislocal AND NOT connoinherit,
                       pg_catalog.pg_get_expr(conbin,conrelid)
                FROM pg_catalog.pg_constraint WHERE conrelid=to_regclass(?) AND conname=?
                """)) {
            statement.setString(1,qualified(table));
            statement.setString(2,name);
            try (var rows=statement.executeQuery()) {
                if (rows.next()!=present) throw new IllegalStateException(rejection);
                if (present && (!rows.getBoolean(1) || !("(("+column+" = 0) OR ("+column+" = 1))").equals(rows.getString(2))
                        || rows.next())) throw new IllegalStateException(rejection);
            }
        }
    }

    @Override public void createBinaryCheck(Connection db, Relation table, String name, String column) throws SQLException {
        try (var sql=db.createStatement()) {
            sql.execute("ALTER TABLE "+qualified(table)+" ADD CONSTRAINT "+q(name)+" CHECK ("+
                    q(column)+" OPERATOR(pg_catalog.=) 0 OR "+q(column)+" OPERATOR(pg_catalog.=) 1)");
        }
    }

    @Override public void createZeroFilteredIndex(Connection db, Relation table, ZeroFilteredIndex index) throws SQLException {
        String keys=String.join(", ",index.columns().stream().map(PostgresqlTargetSchemaChanges::q).toList());
        try (var sql=db.createStatement()) {
            sql.execute("CREATE INDEX "+q(index.name())+" ON "+qualified(table)+" USING btree ("+keys+") WHERE "
                    +q(index.flag())+" OPERATOR(pg_catalog.=) 0");
        }
    }

    private String verifyIndex(Connection connection, Relation relation, String index, List<String> columns,
                               boolean unique, boolean present, String nameConflict, String changed, String flag) throws SQLException {
        var qualifiedIndex = new Relation(relation.schema(), index);
        if (!present) {
            if (relationExists(connection, qualifiedIndex)) throw new IllegalStateException(nameConflict);
            return null;
        }
        try (var query = connection.prepareStatement("""
                SELECT i.indisunique,i.indisvalid AND i.indisready AND i.indislive,i.indnkeyatts,i.indnatts,
                       am.amname,i.indexprs IS NULL,
                       ARRAY(SELECT a.attname::text FROM unnest(i.indkey) WITH ORDINALITY k(attnum,ord)
                             JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=k.attnum ORDER BY k.ord),
                       NOT EXISTS(SELECT 1 FROM unnest(i.indoption) AS option(bits) WHERE option.bits<>0),
                       cls.oid::text,pg_relation_filenode(cls.oid)::text,
                       NOT EXISTS(SELECT 1 FROM pg_constraint WHERE conindid=i.indexrelid),
                       pg_catalog.pg_get_expr(i.indpred,i.indrelid)
                FROM pg_index i JOIN pg_class cls ON cls.oid=i.indexrelid JOIN pg_am am ON am.oid=cls.relam
                WHERE i.indexrelid=to_regclass(?) AND i.indrelid=to_regclass(?)
                """)) {
            query.setString(1, qualified(qualifiedIndex));
            query.setString(2, qualified(relation));
            try (var rows = query.executeQuery()) {
                if (!rows.next() || rows.getBoolean(1) != unique || !rows.getBoolean(2)
                        || rows.getInt(3) != columns.size() || rows.getInt(4) != columns.size()
                        || !"btree".equals(rows.getString(5)) || !rows.getBoolean(6)
                        || !columns.equals(Arrays.asList((String[]) rows.getArray(7).getArray())) || !rows.getBoolean(8)
                        || rows.getString(10) == null || !rows.getBoolean(11)) throw new IllegalStateException(changed);
                String predicate=rows.getString(12);
                if (flag==null ? predicate!=null : !("("+flag+" = 0)").equals(predicate)
                        && !("("+flag+" = (0)::numeric)").equals(predicate)) throw new IllegalStateException(changed);
                return rows.getString(9) + ":" + rows.getString(10);
            }
        }
    }

    @Override public void verifyNullableColumn(Connection connection, Relation relation, String column, String declaration,
                                               String rejection) throws SQLException {
        String expected = declaration.toLowerCase(Locale.ROOT).replace("decimal(", "numeric(");
        try (var query = connection.prepareStatement("""
                SELECT format_type(atttypid,atttypmod),NOT attnotnull AND NOT atthasdef AND attgenerated='' AND attidentity=''
                FROM pg_attribute WHERE attrelid=to_regclass(?) AND attname=? AND NOT attisdropped
                """)) {
            query.setString(1, qualified(relation));
            query.setString(2, column);
            try (var rows = query.executeQuery()) {
                if (!rows.next() || !expected.equals(rows.getString(1)) || !rows.getBoolean(2))
                    throw new IllegalStateException(rejection);
            }
        }
    }

    @Override public void addColumn(Connection connection, Relation relation, AddedColumn column) throws SQLException {
        String table = qualified(relation), name = q(column.name());
        try (var sql = connection.createStatement()) {
            if (column.standardStrings()) sql.execute("SET LOCAL standard_conforming_strings TO on");
            String defaultClause = column.constant() == null ? "" : " DEFAULT (" + column.constant() + ")::bigint NOT NULL";
            sql.execute("ALTER TABLE ONLY " + table + " ADD COLUMN " + name + " " + column.declaration() + defaultClause);
            if (column.lowerCaseSource() != null) {
                sql.executeUpdate("UPDATE ONLY " + table + " SET " + name + "=pg_catalog.translate(" + q(column.lowerCaseSource())
                        + ",'ABCDEFGHIJKLMNOPQRSTUVWXYZ','abcdefghijklmnopqrstuvwxyz')");
                sql.execute("ALTER TABLE ONLY " + table + " ALTER COLUMN " + name + " SET NOT NULL");
            }
            if (column.comment() != null) sql.execute("COMMENT ON COLUMN " + table + "." + name + " IS " + literal(column.comment()));
        }
    }

    @Override public void dropColumn(Connection connection, Relation relation, String column) throws SQLException {
        try (var sql = connection.createStatement()) {
            sql.execute("ALTER TABLE ONLY " + qualified(relation) + " DROP COLUMN " + q(column) + " RESTRICT");
        }
    }

    @Override public void widenColumn(Connection connection, Relation relation, String column, String declaration,
                                      String comment) throws SQLException {
        String table = qualified(relation), name = q(column);
        try (var sql = connection.createStatement()) {
            sql.execute("SET LOCAL standard_conforming_strings TO on");
            if (declaration != null) sql.execute("ALTER TABLE ONLY " + table + " ALTER COLUMN " + name + " TYPE " + declaration);
            if (comment != null) sql.execute("COMMENT ON COLUMN " + table + "." + name + " IS " + literal(comment));
        }
    }

    @Override public void setIntegerDefault(Connection connection, Relation relation, String column, Long value)
            throws SQLException {
        try (var sql = connection.createStatement()) {
            sql.execute("ALTER TABLE ONLY " + qualified(relation) + " ALTER COLUMN " + q(column)
                    + (value == null ? " DROP DEFAULT" : " SET DEFAULT " + literal(value.toString())));
        }
    }

    @Override public void alter(Connection connection, Relation relation, Alteration kind, String name, String value)
            throws SQLException {
        String table = qualified(relation);
        try (var sql = connection.createStatement()) {
            switch (kind) {
                case COLUMN_RENAME -> sql.execute("ALTER TABLE ONLY " + table + " RENAME COLUMN " + q(name) + " TO " + q(value));
                case COLUMN_SET_NOT_NULL -> sql.execute("ALTER TABLE ONLY " + table + " ALTER COLUMN " + q(name) + " SET NOT NULL");
                case COLUMN_DROP_NOT_NULL -> sql.execute("ALTER TABLE ONLY " + table + " ALTER COLUMN " + q(name) + " DROP NOT NULL");
                case COMMENT -> {
                    sql.execute("SET LOCAL standard_conforming_strings TO on");
                    String object = name == null ? "TABLE " + table : "COLUMN " + table + "." + q(name);
                    sql.execute("COMMENT ON " + object + " IS " + literal(value));
                }
                case TABLE_TRUNCATE -> sql.execute("TRUNCATE TABLE ONLY " + table + " CONTINUE IDENTITY RESTRICT");
                case TABLE_DROP -> sql.execute("DROP TABLE " + table + " RESTRICT");
                case TABLE_RENAME -> sql.execute("ALTER TABLE ONLY " + table + " RENAME TO " + q(value));
                case INDEX_REBUILD -> sql.execute("REINDEX INDEX " + qualified(new Relation(relation.schema(), name)));
                case INDEX_RENAME -> sql.execute("ALTER INDEX " + qualified(new Relation(relation.schema(), name)) + " RENAME TO " + q(value));
                case INDEX_DROP -> sql.execute("DROP INDEX " + qualified(new Relation(relation.schema(), name)));
            }
        }
    }

    private static String literal(String value) {
        return value == null ? "NULL" : "'" + value.replace("'", "''") + "'";
    }
}
