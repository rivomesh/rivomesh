package io.github.rivomesh;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.JdbcWorkspaceWriteProvider.*;

import java.io.IOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Objects;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

/** Parameterized DML and statement evidence shared by the PostgreSQL and openGauss write dialects. */
final class PgWorkspaceStatements {
    private PgWorkspaceStatements() {}

    @FunctionalInterface
    interface OpenConnection {
        Connection open() throws SQLException;
    }

    static Outcome executeReviewedSql(OpenConnection open, String sql, BeforeCommit verify,
                                      Function<SQLException, String> failureCode,
                                      Function<SQLException, SqlFailure> diagnostics) {
        Connection connection = null;
        boolean committing = false;
        Integer affected = null;
        try {
            verify.verify();
            connection = open.open();
            connection.setNetworkTimeout(Runnable::run, 7000);
            connection.setAutoCommit(false);
            try (var settings = connection.createStatement()) {
                settings.execute("SET LOCAL statement_timeout = '5s'");
            }
            try (var command = connection.createStatement()) {
                command.setEscapeProcessing(false);
                command.setQueryTimeout(5);
                command.setFetchSize(128);
                if (command.execute(sql)) {
                    long count = 0;
                    try (var result = command.getResultSet()) {
                        while (result.next()) count++;
                    }
                    if (count <= Integer.MAX_VALUE) affected = (int) count;
                } else if (command.getUpdateCount() >= 0) {
                    affected = command.getUpdateCount();
                }
                if (command.getMoreResults() || command.getUpdateCount() != -1)
                    throw new Rejection("WORKSPACE_WRITE_SQL_UNSUPPORTED");
            }
            verify.verify();
            committing = true;
            connection.commit();
            return new Outcome(State.COMMITTED, "WORKSPACE_WRITE_COMMITTED",
                    new StatementEvidence(sql, List.of(), affected, null));
        } catch (SQLException failure) {
            if (!committing) rollback(connection);
            return new Outcome(committing ? State.OUTCOME_UNKNOWN : State.ROLLED_BACK,
                    committing ? "WORKSPACE_WRITE_OUTCOME_UNKNOWN" : reviewedFailure(failure, failureCode),
                    new StatementEvidence(sql, List.of(), affected, failure.getSQLState()), null, diagnostics.apply(failure));
        } catch (RuntimeException | IOException failure) {
            if (!committing) rollback(connection);
            String code = failure instanceof Rejection rejection ? rejection.getMessage() : "WORKSPACE_WRITE_REAUTHORIZATION_FAILED";
            return new Outcome(committing ? State.OUTCOME_UNKNOWN : State.ROLLED_BACK,
                    committing ? "WORKSPACE_WRITE_OUTCOME_UNKNOWN" : code,
                    new StatementEvidence(sql, List.of(), affected, null));
        } finally {
            if (connection != null) try { connection.close(); } catch (SQLException ignored) { }
        }
    }

    private static String reviewedFailure(SQLException failure, Function<SQLException, String> failureCode) {
        if ("42501".equals(failure.getSQLState())) return "WORKSPACE_WRITE_CONNECTION_PERMISSION_DENIED";
        if ("42601".equals(failure.getSQLState())) return "WORKSPACE_WRITE_SQL_SYNTAX";
        return failureCode.apply(failure);
    }

    static void rollback(Connection connection) {
        if (connection != null) try { connection.rollback(); } catch (SQLException ignored) { /* Session close also aborts. */ }
    }

    static void beginRestricted(Connection connection) throws SQLException {
        connection.setAutoCommit(false);
        statement(connection, "SET TRANSACTION ISOLATION LEVEL READ COMMITTED");
        statement(connection, "SET LOCAL search_path TO pg_catalog");
        statement(connection, "SET LOCAL statement_timeout TO '3s'");
    }

    static void statement(Connection connection, String sql) throws SQLException {
        try (var statement = prepare(connection, sql)) {
            statement.execute();
        }
    }

    static String outcomeCode(SQLException error) {
        String state = error.getSQLState();
        if (state == null) return "WORKSPACE_WRITE_FAILED";
        if (state.startsWith("23")) return "WORKSPACE_WRITE_CONSTRAINT_FAILED";
        return switch (state) {
            case "42501" -> "WORKSPACE_WRITE_PROFILE_REJECTED";
            case "57014", "55P03" -> "WORKSPACE_WRITE_TIMEOUT";
            default -> "WORKSPACE_WRITE_FAILED";
        };
    }

    static Mutation mutation(Table spec, Change change) {
        return mutation(spec,change,Map.of());
    }

    private static final Set<String> COMPARE_AS_TEXT = Set.of("text[]","jsonb","json","nvarchar2","clob","numeric");

    private static String placeholder(String name, Type type, Map<String,String> casts) {
        String cast=casts.get(name);
        if (cast==null) return parameter(type);
        var nativeType=PgGridType.byCast(cast);
        if (nativeType==null || nativeType.bindingOid()!=oid(type)) throw rejected();
        return "?::pg_catalog."+cast;
    }

    static Mutation mutation(Table spec, Change change, Map<String,String> casts) {
        var columns = change.values().keySet().stream().sorted().toList();
        var bindings = new ArrayList<BoundValue>();
        String sql;
        if (change.operation() == Operation.INSERT) {
            var names = new ArrayList<String>();
            names.add(quote(spec.key()));
            bindings.add(new BoundValue(spec.key(), spec.keyType(), change.key()));
            for (String column : columns) {
                names.add(quote(column));
                bindings.add(new BoundValue(column, spec.fields().get(column), change.values().get(column)));
            }
            sql = "INSERT INTO " + qualified(spec) + " (" + String.join(", ", names) + ") VALUES ("
                    + String.join(", ", bindings.stream().map(value -> placeholder(value.column(),value.type(),casts)).toList()) + ")";
        } else if (change.operation() == Operation.UPDATE || change.operation() == Operation.DELETE) {
            boolean deleting = change.operation() == Operation.DELETE;
            if (deleting && (!spec.allowDelete() || !columns.isEmpty()
                    || !change.expected().keySet().equals(spec.fields().keySet()))) throw rejected();
            var assignments = new ArrayList<String>();
            List<String> predicates = new ArrayList<>();
            for (String column : columns) {
                Type type = spec.fields().get(column);
                assignments.add(quote(column) + " = " + placeholder(column,type,casts));
                bindings.add(new BoundValue(column, type, change.values().get(column)));
            }
            predicates.add("q." + quote(spec.key()) + " OPERATOR(pg_catalog.=) " + parameter(spec.keyType()));
            bindings.add(new BoundValue(spec.key(), spec.keyType(), change.key()));
            if (!change.expected().keySet().containsAll(change.values().keySet())) throw rejected();
            for (String column : change.expected().keySet().stream().sorted().toList()) {
                Type type = spec.fields().get(column);
                // Compare the complete original textual representation, including JSON numeric scale.
                predicates.add(casts.containsKey(column) && COMPARE_AS_TEXT.contains(casts.get(column))
                        ? "q."+quote(column)+"::pg_catalog.text COLLATE pg_catalog.\"C\" IS NOT DISTINCT FROM ?::pg_catalog.text"
                        : casts.containsKey(column)
                        ? "q."+quote(column)+" IS NOT DISTINCT FROM "+placeholder(column,type,casts)
                        : oldValuePredicate(column, type));
                bindings.add(new BoundValue(column, type, change.expected().get(column)));
            }
            String target = "ONLY " + qualified(spec) + " AS q";
            sql = (deleting ? "DELETE FROM " + target : "UPDATE " + target + " SET " + String.join(", ", assignments))
                    + " WHERE " + String.join(" AND ", predicates);
        } else throw rejected();
        return new Mutation(sql, List.copyOf(bindings));
    }

    static String oldValuePredicate(String column, Type type) {
        String expression = "q." + quote(column);
        if (type == Type.TEXT) expression += " COLLATE pg_catalog.\"C\"";
        return expression + " IS NOT DISTINCT FROM " + parameter(type);
    }

    record Mutation(String sql, List<BoundValue> bindings) {
        PreparedStatement prepare(Connection connection) throws SQLException {
            var statement = PgWorkspaceStatements.prepare(connection, sql);
            try {
                int ordinal = 1;
                for (BoundValue value : bindings) value.bind(statement, ordinal++);
                return statement;
            } catch (SQLException | RuntimeException failure) {
                statement.close();
                throw failure;
            }
        }
    }

    // Compatibility modes may coerce values without reporting a JDBC failure.
    // Compare the final row with the approved values before releasing the lock.
    static void verifyStoredRow(Connection db, Table table, Change change, Map<String,String> casts) throws SQLException {
        var names=new ArrayList<String>();
        names.add(table.key());
        names.addAll(table.fields().keySet().stream().sorted().toList());
        var projection=String.join(",",names.stream().map(PgWorkspaceStatements::quote).toList());
        // Compare normalized JSON and array literals using the same type and session as the write.
        var normalizedFields=names.stream().filter(n->change.values().containsKey(n)
                && ("jsonb".equals(casts.get(n)) || "text[]".equals(casts.get(n)))).toList();
        for(String name:normalizedFields)projection+=",?::pg_catalog."+casts.get(name)+"::pg_catalog.text";
        var sql="SELECT "+projection+" FROM ONLY "+qualified(table)+" WHERE "+quote(table.key())
                +" OPERATOR(pg_catalog.=) ?::pg_catalog."+nativeType(table.keyType())+" LIMIT 2";
        try (var statement=prepare(db,sql)) {
            int parameter=1;
            for (String name:normalizedFields) {
                var approved=change.values().get(name);
                statement.setString(parameter++,approved.isNull()?null:approved.asText());
            }
            if (table.keyType()==Type.INTEGER) statement.setInt(parameter,change.key().intValue());
            else statement.setLong(parameter,change.key().longValue());
            try (var rows=statement.executeQuery()) {
                if (change.operation()==Operation.DELETE) {
                    if (rows.next()) throw new Rejection("WORKSPACE_WRITE_ROW_CHANGED");
                    return;
                }
                if (!rows.next()) throw new Rejection("WORKSPACE_WRITE_ROW_CHANGED");
                for (int i=0;i<names.size();i++) {
                    String name=names.get(i);
                    var value=i==0 ? change.key() : change.values().getOrDefault(name,change.expected().get(name));
                    int normalized=normalizedFields.indexOf(name);
                    String expected=normalized>=0 ? rows.getString(names.size()+normalized+1)
                            : value==null || value.isNull()?null:value.asText();
                    if (!sameValue(casts.get(name),expected,rows.getString(i+1)))
                        throw new Rejection("WORKSPACE_WRITE_ROW_CHANGED");
                }
                if (rows.next()) throw new Rejection("WORKSPACE_WRITE_ROW_CHANGED");
            }
        }
    }

    static boolean sameValue(String cast, String expected, String stored) {
        if (Objects.equals(expected, stored)) return true;
        if (expected == null || stored == null) return false;
        if ("uuid".equals(cast)) return expected.equalsIgnoreCase(stored);
        if ("timestamptz".equals(cast)) {
            try {
                return java.time.OffsetDateTime.parse(expected.replace(' ', 'T'))
                        .isEqual(java.time.OffsetDateTime.parse(stored.replace(' ', 'T')));
            } catch (java.time.DateTimeException invalid) { return false; }
        }
        var type=PgGridType.byCast(cast);
        return type!=null && GridScalar.same(type.jdbc,expected,stored);
    }

    static final class Execution {
        Mutation mutation;
        Integer affectedRows;
        final boolean multiple;
        final List<StatementEvidence> batch = new ArrayList<>();

        Execution(boolean multiple) { this.multiple = multiple; }

        void apply(Connection connection, Table table, Change change) throws SQLException {
            apply(connection,mutation(table,change));
        }

        void applyGrid(Connection connection, Table table, Change change, Map<String,String> casts) throws SQLException {
            if (change.operation()!=Operation.INSERT && !change.expected().keySet().equals(table.fields().keySet()))
                throw rejected();
            apply(connection,mutation(table,change,casts));
            if (!casts.isEmpty()) verifyStoredRow(connection,table,change,casts);
        }

        void apply(Connection connection, Mutation next) throws SQLException {
            try (var command = next.prepare(connection)) {
                mutation = next;
                affectedRows = command.executeUpdate();
                if (affectedRows != 1) throw new Rejection("WORKSPACE_WRITE_ROW_CHANGED");
                if (multiple) capture(null);
            }
        }

        private StatementEvidence evidence(String sqlState) {
            return mutation == null ? null : new StatementEvidence(mutation.sql(),
                    mutation.bindings().stream().map(BoundValue::parameter).toList(), affectedRows, sqlState);
        }

        void capture(String sqlState) {
            var statement = evidence(sqlState);
            if (statement != null) batch.add(statement);
            mutation = null;
            affectedRows = null;
        }

        Outcome outcome(State state, String code, SqlFailure failure) {
            String sqlState = failure == null ? null : failure.sqlState();
            if (!multiple) return new Outcome(state, code, evidence(sqlState), null, failure);
            capture(sqlState);
            return new Outcome(state, code, null, batch, failure);
        }
    }

    record BoundValue(String column, Type type, JsonNode value) {
        Parameter parameter() {
            return new Parameter(type, value.isNull() ? null : value.asText());
        }

        void bind(PreparedStatement statement, int index) throws SQLException {
            if (value.isNull()) statement.setNull(index, Types.NULL);
            else switch (type) {
                case BOOLEAN -> statement.setBoolean(index, value.booleanValue());
                case INTEGER -> statement.setInt(index, value.intValue());
                case BIGINT -> statement.setLong(index, value.longValue());
                case TEXT -> statement.setString(index, value.textValue());
            }
        }
    }

    static Map<String, Integer> oids(Table table) {
        var result = new HashMap<String, Integer>();
        result.put(table.key(), oid(table.keyType()));
        table.fields().forEach((name, type) -> result.put(name, oid(type)));
        return result;
    }

    private static int oid(Type type) {
        return switch (type) {
            case BOOLEAN -> 16;
            case INTEGER -> 23;
            case BIGINT -> 20;
            case TEXT -> 25;
        };
    }

    static String nativeType(Type type) {
        return switch (type) {
            case BOOLEAN -> "bool";
            case INTEGER -> "int4";
            case BIGINT -> "int8";
            case TEXT -> "text";
        };
    }

    private static String parameter(Type type) { return "?::pg_catalog." + nativeType(type); }
    static String qualified(Table table) { return quote(table.schema()) + "." + quote(table.name()); }
    static String quote(String name) { return PgIdentifier.quote(name); }

    static PreparedStatement prepare(Connection connection, String sql) throws SQLException {
        var statement = connection.prepareStatement(sql);
        statement.setQueryTimeout(3);
        return statement;
    }

    static Rejection rejected() { return new Rejection("WORKSPACE_WRITE_PROFILE_REJECTED"); }
}
