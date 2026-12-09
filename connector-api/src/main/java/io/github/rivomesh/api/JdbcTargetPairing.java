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
