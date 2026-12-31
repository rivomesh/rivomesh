package io.github.rivomesh.api;

import io.github.rivomesh.cdc.TableSchema;

import java.sql.Connection;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.Set;

/** Native conversion rules that apply to a particular source and destination pair. */
public interface JdbcTargetPairing {
    String sourceProduct();
    Set<String> targetProducts();

    record NativeType(String declaration, int jdbcType, String typeName, Integer precision, Integer scale) {
        public NativeType(String declaration, int jdbcType, String typeName) {
            this(declaration, jdbcType, typeName, null, null);
        }

        public boolean matches(int actualJdbcType, String actualTypeName) {
            return jdbcType == actualJdbcType && typeName.equalsIgnoreCase(actualTypeName);
        }

        public boolean matches(ResultSetMetaData metadata, int index) throws SQLException {
            return matches(metadata.getColumnType(index), metadata.getColumnTypeName(index))
                    && (precision == null || precision == metadata.getPrecision(index))
                    && (scale == null || scale == metadata.getScale(index));
        }
    }

    /** The same provider owns negotiation, the named codec and post-DDL verification. */
    interface NativePlan extends FidelityProvider.Inspector {
        String fidelityProfile();
        void prepareSession(Connection db, FidelityProvider.Description verified) throws SQLException;
        PhysicalTable physicalTable(FidelityProvider.Description verified, ConversionPlan conversion);
    }

    /** Statement fragments are rendered by the installed product from an inspected descriptor only. */
    interface PhysicalTable {
        String tableCollation();
        String columnSuffix(String name);
        boolean identity(String name);
        void verify(Connection db, String namespace, String name, TableSchema source) throws Exception;
    }

    default boolean supportsNativeTypes() { return false; }

    /** Returns an exact native mapping, or null to retain the standard conversion. */
    default NativeType nativeType(TableSchema table, TableSchema.Column column) { return null; }

    /** Published profile identifiers must keep their mappings stable across releases. */
    default Set<String> nativeTypeProfiles() { return Set.of(); }

    default NativeType nativeType(String profile, TableSchema table, TableSchema.Column column) { return null; }

    /** Adapts bytes for JDBC writes and key predicates under a named native profile. */
    default byte[] binaryParameter(String profile, TableSchema table, TableSchema.Column column, byte[] value) {
        return value;
    }

    /** Checks target catalog details that JDBC metadata cannot represent reliably. */
    default void checkNativeTypes(String profile, Connection connection, String namespace, String relation,
                                  TableSchema table) throws SQLException {}


    default void validateProjection(TableSchema table) {}

    /** Checks the native profile and optionally returns its identity for a connection preview. */
    default String checkConnection(Connection connection) throws SQLException { return null; }

    default String columnCollation(TableSchema table, TableSchema.Column column) { return ""; }

    default String tableCollation() { return null; }

    default Boolean columnMatches(TableSchema.Column column, ResultSetMetaData metadata, int index)
            throws SQLException { return null; }

    default void checkTable(Connection connection, String namespace, String relation, TableSchema table)
            throws SQLException {}
}
