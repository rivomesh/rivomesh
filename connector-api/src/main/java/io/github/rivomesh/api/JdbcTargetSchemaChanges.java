package io.github.rivomesh.api;

import io.github.rivomesh.api.JdbcTargetMaintenance.Relation;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Read native schema evidence and apply validated changes inside a caller-owned transaction. */
public interface JdbcTargetSchemaChanges {
    enum RecoveryBudget { STANDARD, BOUNDED }
    enum RecoveryRole { COORDINATOR, PARTICIPANT }

    record RecoveryConnection(String driver, Map<String, String> properties) {
        public RecoveryConnection { properties = Map.copyOf(properties); }
    }

    /** Select the connector driver and connection properties for schema recovery. */
    default RecoveryConnection recoveryConnection(RecoveryBudget budget) {
        throw new UnsupportedOperationException("JDBC_TARGET_SCHEMA_RECOVERY_UNSUPPORTED");
    }

    /** Start a transaction and initialize the native session before acquiring recovery locks. */
    default void beginRecovery(Connection connection, RecoveryRole role) throws SQLException {
        throw new UnsupportedOperationException("JDBC_TARGET_SCHEMA_RECOVERY_UNSUPPORTED");
    }

    /** Probe the optional durable recovery ledger before reading a previous receipt. */
    default boolean recoveryReceiptExists(Connection connection, Relation receipt) throws SQLException {
        throw new UnsupportedOperationException("JDBC_TARGET_SCHEMA_RECOVERY_UNSUPPORTED");
    }

    /** Compatibility errors and index plan actions for a target's reviewed schema changes. */
    record ReviewPolicy(String invalidScope, String changedCut, String incompleteSnapshot, String indexPlanRequired,
                        String indexNameConflict, String relationRequired, Set<String> indexActions) {
        public ReviewPolicy { indexActions = Set.copyOf(indexActions); }
    }

    default ReviewPolicy reviewPolicy() {
        return new ReviewPolicy("JDBC_SCHEMA_REVIEW_SCOPE_INVALID", "JDBC_SCHEMA_REVIEW_CUT_CHANGED",
                "JDBC_SCHEMA_REVIEW_SNAPSHOT_INCOMPLETE", "JDBC_SCHEMA_REVIEW_INDEX_PLAN_REQUIRED",
                "JDBC_SCHEMA_REVIEW_INDEX_EXISTS", "JDBC_SCHEMA_REVIEW_RELATION_REQUIRED", Set.of("CREATE", "DOWNGRADE_UNIQUE"));
    }

    enum WitnessScope { STORAGE, SPLIT_STORAGE, UNPARTITIONED }

    record RelationWitness(String object, String storage, String server, String database) {}

    record AddedColumn(String name, String declaration, Long constant, String lowerCaseSource, String comment,
                       boolean standardStrings) {}

    record IndexChange(String name, List<String> columns, boolean sourceUnique,
                       @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_DEFAULT)
                       boolean drop,
                       @com.fasterxml.jackson.annotation.JsonInclude(com.fasterxml.jackson.annotation.JsonInclude.Include.NON_NULL)
                       String renameTo) {}

    enum Alteration { COLUMN_RENAME, COLUMN_SET_NOT_NULL, COLUMN_DROP_NOT_NULL, COMMENT,
        TABLE_TRUNCATE, TABLE_DROP, TABLE_RENAME, INDEX_REBUILD, INDEX_RENAME, INDEX_DROP }

    /** A decoded lifecycle event mapped to validated target commands. Physical names are resolved by the host. */
    record LifecycleChange(Alteration alteration, String name, String value) {}

    RelationWitness relationWitness(Connection connection, Relation relation, WitnessScope scope, String rejection)
            throws SQLException;

    boolean relationExists(Connection connection, Relation relation) throws SQLException;

    boolean columnNullable(Connection connection, Relation relation, String column, String rejection) throws SQLException;

    String comment(Connection connection, Relation relation, String column, String rejection) throws SQLException;

    boolean tableHasRows(Connection connection, Relation relation, String rejection) throws SQLException;

    void requireUniqueConstraintRemoved(Connection connection, Relation relation, String constraint, String column,
                                        String rejection) throws SQLException;

    void verifyColumnAddition(Connection connection, Relation relation, String column, boolean nullable, String comment,
                              Long defaultInteger, String rejection) throws SQLException;

    String integerDefault(Connection connection, Relation relation, String column, String rejection) throws SQLException;

    boolean integerDefaultMatches(Long value, String expression);

    String varcharEvidence(Connection connection, Relation relation, String column, long width, String expectedComment,
                           String rejection) throws SQLException;

    String columnDropEvidence(Connection connection, Relation relation, String column, String rejection) throws SQLException;

    String verifyOrdinaryIndex(Connection connection, Relation relation, String index, List<String> columns,
                               boolean unique, boolean present, String nameConflict, String changed) throws SQLException;

    /** Non-unique btree restricted to rows whose numeric flag equals zero. Never carries SQL. */
    record ZeroFilteredIndex(String name, List<String> columns, String flag) {
        public ZeroFilteredIndex {
            columns=List.copyOf(columns);
            if (!name.matches("[a-z_][a-z0-9_]{0,62}") || !flag.matches("[a-z_][a-z0-9_]{0,62}")
                    || columns.isEmpty() || columns.size()>32 || columns.stream().distinct().count()!=columns.size()
                    || columns.stream().anyMatch(c -> !c.matches("[a-z_][a-z0-9_]{0,62}")))
                throw new IllegalArgumentException("INDEX_DEFINITION_INVALID");
        }
    }

    default void verifyZeroFilteredIndex(Connection db, Relation table, ZeroFilteredIndex index,
                                         boolean present, String rejection) throws SQLException {
        throw new IllegalStateException(rejection);
    }

    default void verifyBinaryCheck(Connection db, Relation table, String name, String column,
                                   boolean present, String rejection) throws SQLException {
        throw new IllegalStateException(rejection);
    }

    default void createBinaryCheck(Connection db, Relation table, String name, String column) throws SQLException {
        throw new IllegalStateException("CHECK_PROFILE_UNSUPPORTED");
    }

    default void createZeroFilteredIndex(Connection db, Relation table, ZeroFilteredIndex index) throws SQLException {
        throw new IllegalStateException("INDEX_PROFILE_UNSUPPORTED");
    }

    void verifyNullableColumn(Connection connection, Relation relation, String column, String declaration, String rejection)
            throws SQLException;

    void addColumn(Connection connection, Relation relation, AddedColumn column) throws SQLException;

    void dropColumn(Connection connection, Relation relation, String column) throws SQLException;

    void widenColumn(Connection connection, Relation relation, String column, String declaration, String comment)
            throws SQLException;

    void setIntegerDefault(Connection connection, Relation relation, String column, Long value) throws SQLException;

    void alter(Connection connection, Relation relation, Alteration kind, String name, String value) throws SQLException;
}
