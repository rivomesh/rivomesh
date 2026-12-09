package io.github.rivomesh.platform;

import io.github.rivomesh.api.JdbcSourceRoleReview;
import io.github.rivomesh.api.JdbcWorkspaceProvider;
import io.github.rivomesh.cdc.AnalyticalConnectionV1;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.github.rivomesh.cdc.CatalogSnapshots;
import io.github.rivomesh.cdc.JournalStores;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** Read-only observations about a caller-owned JDBC session. Each result describes one observed prerequisite. */
final class ConnectionRoleChecks {
    enum Role { SOURCE, DESTINATION }
    enum Status { VERIFIED, FAILED, UNKNOWN, NOT_CHECKED }

    record Check(String id, Status status, String evidence, String remedy,
                 @JsonInclude(JsonInclude.Include.NON_EMPTY) Map<String, String> details,
                 @JsonInclude(JsonInclude.Include.NON_EMPTY) List<String> verificationSql) {
        Check(String id, Status status, String evidence, String remedy) {
            this(id, status, evidence, remedy, Map.of(), List.of());
        }

        Check withVerification(Map<String, String> values, String... sql) {
            return new Check(id, status, evidence, remedy, Map.copyOf(values), List.of(sql));
        }
    }

    private static final String DATABASE = "CONNECTION_DATABASE";
    private static final String CATALOG = "DESTINATION_CATALOG";
    private static final String CHECK_ACCESS = "REVIEW_METADATA_ACCESS";
    private static final String CHECK_DATABASE = "REVIEW_CONNECTION_DATABASE";
    private static final String CHECK_SOURCE_READ = "VERIFY_SELECTED_SOURCE_TABLE_READ";
    private static final String CHECK_SOURCE_CDC = "VERIFY_SELECTED_SOURCE_CAPTURE_PROFILE";
    private static final String CHECK_SCHEMA = "REVIEW_DESTINATION_SCHEMA_VISIBILITY";
    private static final long BUDGET_NANOS = TimeUnit.SECONDS.toNanos(5);

    private ConnectionRoleChecks() {}

    static boolean supports(String product) {
        var source = io.github.rivomesh.cdc.DatabaseSources.find(product);
        return source != null && source.topologyReadiness() != null || !sourceReadiness(product).isEmpty() || snapshotOnlyJdbc(product);
    }

    private static boolean snapshotOnlyJdbc(String product) {
        var relational = RelationalConnections.profile(product);
        var review = JdbcConnectionReviews.find(product);
        var workspace = JdbcWorkspaces.find(product);
        return workspace != null && workspace.snapshotOnlySource()
                || relational != null && relational.snapshotRoleCheck()
                || AnalyticalConnectionV1.uses(product, AnalyticalConnectionV1.Transport.PG_MPP)
                || review != null && review.snapshotOnly(product)
                || JdbcWorkspaces.compatiblePg(product) || CatalogSnapshots.jdbcWorkspaceProfile(product);
    }

    /**
     * The database name identifies the connected database or container.
     * A connection may have no default database when its catalog profile supports that scope.
     * The caller supplies a dedicated open connection with driver network timeouts and an overall request deadline.
     */
    static List<Check> inspect(String product, Role role, Connection connection, String expectedDatabase,
                               String businessSchema, String managedSchema) {
        return inspect(product, role, connection, expectedDatabase, businessSchema, managedSchema, null);
    }

    static List<Check> inspect(String product, Role role, Connection connection, String expectedDatabase,
                               String businessSchema, String managedSchema, Map<String, String> connectionProfile) {
        if (!supports(product) || role == null || connection == null) {
            throw new IllegalArgumentException("CONNECTION_ROLE_PROFILE_UNAVAILABLE");
        }
        validateScope(expectedDatabase);
        validateScope(businessSchema);
        validateScope(managedSchema);

        var read = new Reader(product, connection);
        var checks = new ArrayList<Check>();
        Check login = login(connection);
        checks.add(login);
        var sourceProfile = io.github.rivomesh.cdc.DatabaseSources.find(product);
        var topologyReview = sourceProfile == null ? null : sourceProfile.topologyReadiness();
        if (topologyReview != null)
            topologyReview.identity(connectionProfile).forEach(check -> checks.add(convert(check)));
        Observation<String> database = login.status() == Status.VERIFIED ? readDatabase(read)
                : new Observation<>(null, "METADATA_CONNECTION_UNAVAILABLE");
        Check scope = database(product, expectedDatabase, database);
        checks.add(scope);
        boolean scopeObserved = login.status() == Status.VERIFIED
                && (expectedDatabase == null || scope.status() == Status.VERIFIED);
        if (role == Role.SOURCE) {
            checks.add(notChecked("SOURCE_READ", "SOURCE_TABLE_READ_NOT_ATTEMPTED", CHECK_SOURCE_READ));
            var readiness = sourceReadiness(product);
            if (scopeObserved && !readiness.isEmpty()) {
                var workspace = JdbcWorkspaces.find(product);
                var databaseCheck = workspace == null ? null : workspace.sourceDatabaseCheck();
                if (databaseCheck != null)
                    checks.add(observed(databaseCheck.id(), database, equal(databaseCheck.database(), database.value()),
                            databaseCheck.observed(), databaseCheck.rejected(), databaseCheck.remedy()));
                readiness.forEach(probe -> inspectSourceReadiness(read, checks, probe));
            }
            if (scopeObserved && topologyReview != null) {
                topologyReview.source(read, connectionProfile).forEach(check -> checks.add(convert(check)));
            } else if (scopeObserved && snapshotOnlyJdbc(product)) {
                checks.add(notChecked("SOURCE_CDC", "JDBC_SOURCE_SNAPSHOT_ONLY", "SELECT_SNAPSHOT_ONLY_MODE"));
            } else if (checks.stream().anyMatch(check -> check.status() == Status.FAILED)) {
                checks.add(new Check("SOURCE_CDC", Status.FAILED, "CAPTURE_PREREQUISITE_FAILED", CHECK_SOURCE_CDC));
            } else if (!scopeObserved) {
                checks.add(unknown("SOURCE_CDC", "DATABASE_SCOPE_UNVERIFIED", CHECK_DATABASE));
            } else {
                checks.add(notChecked("SOURCE_CDC", "CHANGE_STREAM_NOT_ATTEMPTED", CHECK_SOURCE_CDC));
            }
        } else {
            if (login.status() == Status.VERIFIED) addDestinationReview(read, checks);
            destination(read, checks, scopeObserved, businessSchema, managedSchema);
        }
        return List.copyOf(checks);
    }

    private static void addDestinationReview(Reader read, List<Check> checks) {
        var profile = JdbcConnectionReviews.find(read.product());
        var check = profile == null ? null : profile.destination(read.product(), read);
        if (check != null) checks.add(convert(check));
    }

    static Check vendorIdentity(String product, String version) {
        var workspace = JdbcWorkspaces.find(product);
        if (workspace != null && workspace.roleIdentityEvidence() != null)
            return new Check("CONNECTION_PRODUCT_PROFILE", Status.VERIFIED, workspace.roleIdentityEvidence(), null)
                    .withVerification(Map.of("serverVersion", version), workspace.identityQueries().toArray(String[]::new));
        if (CatalogSnapshots.jdbcWorkspaceProfile(product)) {
            return new Check("CONNECTION_PRODUCT_PROFILE", Status.VERIFIED, product + "_ENGINE_OBSERVED", null)
                    .withVerification(Map.of("serverVersion", version),
                            JdbcWorkspaces.require(product).identityQueries().toArray(String[]::new));
        }
        if (AnalyticalConnectionV1.uses(product, AnalyticalConnectionV1.Transport.PG_MPP))
            return new Check("CONNECTION_PRODUCT_PROFILE", Status.VERIFIED, "MPP_ENGINE_OBSERVED", null)
                    .withVerification(Map.of("serverVersion", version), "SELECT pg_catalog.version()");
        var review = JdbcConnectionReviews.find(product);
        var check = review == null ? null : review.identity(product, version);
        if (check != null) return convert(check);
        throw new IllegalArgumentException("CONNECTION_ROLE_PROFILE_UNAVAILABLE");
    }

    static List<Check> inspectJournal(String product, Connection connection, String namespace, String version) {
        var checks = new ArrayList<Check>();
        Check login = login(connection);
        checks.add(login);
        if (login.status() == Status.VERIFIED) {
            var store = JournalStores.provider(product);
            if (store != null) {
                String key = product + "_JOURNAL_PROFILE";
                try {
                    var observed = store.inspect(connection);
                    if (namespace != null) store.requireCurrentLayout(connection, namespace);
                    var profile = store.connectionProfile();
                    String[] queries = profile == null ? new String[0] : profile.verificationQueries().toArray(String[]::new);
                    checks.add(check(key, observed.writable(), key + "_OBSERVED",
                            product + "_JOURNAL_PRIMARY_REQUIRED", "REVIEW_CONNECTION_PRODUCT")
                            .withVerification(Map.of("serverVersion", observed.version(), "storageProfile", store.profile().id()), queries));
                } catch (SQLException error) {
                    checks.add(unknown(key, key + "_UNAVAILABLE", "REVIEW_CONNECTION_PRODUCT"));
                } catch (IllegalStateException error) {
                    String evidence = error.getMessage();
                    if (JournalStores.externalProduct(product) && (evidence == null || !evidence.matches("[A-Z0-9_]{1,100}")))
                        evidence = key + "_UNAVAILABLE";
                    checks.add(new Check(key, Status.FAILED, evidence, "REVIEW_CONNECTION_PRODUCT"));
                }
            } else {
                checks.add(vendorIdentity(product, version));
            }
            var read = new Reader(product, connection);
            addDestinationReview(read, checks);
            if (JournalStores.externalProduct(product) && workspaceRoleSql(product) == null)
                checks.add(journalSchema(read, product + "_JOURNAL_DATABASE", namespace));
            else checks.add(schema(read, product + "_JOURNAL_DATABASE", namespace));
        }
        checks.add(notChecked(product + "_JOURNAL_WRITE", "JOURNAL_WRITE_NOT_ATTEMPTED", "VERIFY_JOURNAL_GRANTS"));
        return List.copyOf(checks);
    }

    private static Check journalSchema(Reader read, String id, String namespace) {
        if (namespace == null) return notChecked(id, "DESTINATION_SCHEMA_NOT_SELECTED", "SELECT_DESTINATION_SCHEMA");
        try {
            var metadata = read.connection().getMetaData();
            String escape = metadata.getSearchStringEscape();
            String pattern = escape == null || escape.isEmpty() ? namespace : namespace.replace("_", escape + "_");
            try (var schemas = metadata.getSchemas(null, pattern)) {
                for (int rows = 0; rows < 256 && schemas.next(); rows++) {
                    if (namespace.equals(schemas.getString("TABLE_SCHEM")))
                        return new Check(id, Status.VERIFIED, "DESTINATION_SCHEMA_METADATA_VISIBLE", null);
                }
            }
            return unknown(id, "DESTINATION_SCHEMA_METADATA_UNAVAILABLE", CHECK_SCHEMA);
        } catch (SQLException failure) {
            return unknown(id, read.safeError(failure), CHECK_SCHEMA);
        }
    }

    static List<Check> profileUnavailable(Connection connection, String evidence) {
        return List.of(login(connection), unknown("CONNECTION_PRODUCT_PROFILE", evidence, "REVIEW_CONNECTION_PRODUCT"));
    }

    static List<Check> profileMismatch(Connection connection, String expectedProduct) {
        var check = new Check("CONNECTION_PRODUCT_PROFILE", Status.FAILED, "CONNECTION_PROFILE_MISMATCH", "REVIEW_CONNECTION_PRODUCT");
        Map<String, String> details = Map.of("expectedProduct", expectedProduct);
        var workspace = JdbcWorkspaces.find(expectedProduct);
        if (workspace != null && workspace.roleIdentityEvidence() != null)
            return List.of(login(connection), check.withVerification(details, workspace.identityQueries().toArray(String[]::new)));
        if (CatalogSnapshots.jdbcWorkspaceProfile(expectedProduct))
            return List.of(login(connection), check.withVerification(details,
                    JdbcWorkspaces.require(expectedProduct).identityQueries().toArray(String[]::new)));
        if (JdbcWorkspaces.boundRead(expectedProduct) != null) return List.of(login(connection), check.withVerification(details));
        var review = JdbcConnectionReviews.find(expectedProduct);
        var mismatch = review == null ? null : review.mismatch(expectedProduct);
        check = mismatch == null ? check.withVerification(details, "SELECT pg_catalog.version()") : convert(mismatch);
        return List.of(login(connection), check);
    }

    private static Check login(Connection connection) {
        try {
            return check("LOGIN", !connection.isClosed(), "JDBC_SESSION_OPENED", "JDBC_SESSION_CLOSED",
                    "REVIEW_CONNECTION_LOGIN");
        } catch (SQLException failure) {
            return unknown("LOGIN", "JDBC_SESSION_STATUS_UNAVAILABLE", "REVIEW_CONNECTION_LOGIN");
        }
    }

    private static final JdbcWorkspaceProvider.RoleSql MPP_ROLE_SQL = new JdbcWorkspaceProvider.RoleSql(
            "SELECT pg_catalog.current_database()", "SELECT 1 FROM pg_catalog.pg_namespace LIMIT 1", """
                    SELECT pg_catalog.has_schema_privilege(oid, 'USAGE')
                    FROM pg_catalog.pg_namespace WHERE nspname = ? LIMIT 1
                    """, true);

    private static JdbcWorkspaceProvider.RoleSql workspaceRoleSql(String product) {
        if (RelationalConnections.clusterCatalog(product)
                || AnalyticalConnectionV1.uses(product, AnalyticalConnectionV1.Transport.PG_MPP)) return MPP_ROLE_SQL;
        var workspace = JdbcWorkspaces.supports(product) ? JdbcWorkspaces.require(product).roleSql() : null;
        if (workspace != null) return workspace;
        var review = JdbcConnectionReviews.find(product);
        return review == null ? null : review.roleSql();
    }

    private static Observation<String> readDatabase(Reader read) {
        var profile = workspaceRoleSql(read.product);
        if (profile == null) throw new AssertionError(read.product);
        return read.query(profile.currentDatabase(), row -> {
            String name = row.getString(1);
            var workspace = JdbcWorkspaces.find(read.product);
            return workspace == null ? name : workspace.normalizeCatalogName(name);
        });
    }

    private static List<io.github.rivomesh.api.JdbcWorkspaceProvider.SourceReadiness> sourceReadiness(String product) {
        var workspace = JdbcWorkspaces.find(product);
        if (workspace != null && !workspace.sourceReadinessChecks().isEmpty()) return workspace.sourceReadinessChecks();
        var review = JdbcConnectionReviews.find(product);
        var source = io.github.rivomesh.cdc.DatabaseSources.find(review == null ? product : review.readinessSource(product));
        return source == null ? List.of() : source.readinessChecks();
    }

    private static void inspectSourceReadiness(Reader read, List<Check> checks,
                                               io.github.rivomesh.api.JdbcWorkspaceProvider.SourceReadiness readiness) {
        var probe = read.query(readiness.sql(), row -> {
            var conditions = new LinkedHashMap<String, Boolean>();
            for (var condition : readiness.conditions()) conditions.put(condition.id(), condition.predicate().test(row));
            return conditions;
        });
        for (var condition : readiness.conditions()) {
            Boolean valid = probe.value() == null ? null : probe.value().get(condition.id());
            checks.add(observed(condition.id(), probe, valid, condition.observed(), condition.rejected(), condition.remedy()));
        }
    }

    private static void destination(Reader read, List<Check> checks, boolean scopeObserved, String business, String managed) {
        if (scopeObserved) {
            destinationMetadata(read, checks, business, managed);
        } else {
            for (String id : List.of(CATALOG, "DESTINATION_BUSINESS_SCHEMA", "DESTINATION_MANAGED_SCHEMA")) {
                checks.add(notChecked(id, "DATABASE_SCOPE_UNVERIFIED", CHECK_DATABASE));
            }
        }
        checks.add(notChecked("DESTINATION_DDL", "DESTINATION_DDL_NOT_ATTEMPTED", "VERIFY_DESTINATION_DDL_PROFILE"));
        checks.add(notChecked("DESTINATION_WRITE", "DESTINATION_WRITE_NOT_ATTEMPTED", "VERIFY_DESTINATION_WRITE_PROFILE"));
        checks.add(notChecked("DESTINATION_RECEIPT", "DESTINATION_RECEIPT_NOT_ATTEMPTED", "VERIFY_DESTINATION_RECEIPT_PROFILE"));
    }

    private static void destinationMetadata(Reader read, List<Check> checks, String business, String managed) {
        var profile = workspaceRoleSql(read.product);
        if (profile == null) throw new AssertionError(read.product);
        var catalog = read.query(profile.catalog(), row -> true);
        checks.add(observed(CATALOG, catalog, catalog.value(), "DESTINATION_CATALOG_ROW_VISIBLE",
                "DESTINATION_CATALOG_UNAVAILABLE", CHECK_ACCESS));
        checks.add(schema(read, "DESTINATION_BUSINESS_SCHEMA", business));
        checks.add(schema(read, "DESTINATION_MANAGED_SCHEMA", managed));
    }

    private static Check schema(Reader read, String id, String name) {
        if (name == null) return notChecked(id, "DESTINATION_SCHEMA_NOT_SELECTED", "SELECT_DESTINATION_SCHEMA");
        var profile = workspaceRoleSql(read.product);
        if (profile == null) throw new AssertionError(read.product);
        String sql = profile.schema();
        boolean schemaReturnsUsage = profile.schemaReturnsUsage();
        if (schemaReturnsUsage) {
            var usage = read.query(sql, row -> bool(row, 1), name);
            return observed(id, usage, usage.value(), "DESTINATION_SCHEMA_USAGE_OBSERVED",
                    "DESTINATION_SCHEMA_USAGE_DENIED", "REVIEW_DESTINATION_SCHEMA_USAGE");
        }
        var visible = read.query(sql, row -> true, name);
        return observed(id, visible, visible.value(), "DESTINATION_SCHEMA_METADATA_VISIBLE",
                "DESTINATION_SCHEMA_METADATA_UNAVAILABLE", CHECK_SCHEMA);
    }

    private static Check database(String product, String expected, Observation<String> database) {
        if (database.failure() != null) return unknown(DATABASE, database.failure(), CHECK_DATABASE);
        String actual = database.value();
        if (actual == null || actual.isBlank()) {
            var catalog = CatalogSnapshots.connectionProfile(product);
            var review = catalog == null ? JdbcConnectionReviews.find(product) : JdbcConnectionReviews.forCatalog(catalog.endpointPrefix());
            var missing = review == null ? null : review.missingDatabase(expected);
            if (missing != null) return convert(missing);
            return unknown(DATABASE, "DATABASE_SCOPE_UNAVAILABLE", CHECK_DATABASE);
        }
        if (expected == null) return check(DATABASE, true, "CONNECTED_DATABASE_OBSERVED", "DATABASE_SCOPE_UNAVAILABLE", CHECK_DATABASE);
        return check(DATABASE, expected.equals(actual), "DATABASE_MATCHED", "DATABASE_MISMATCHED", CHECK_DATABASE);
    }

    private static Check convert(io.github.rivomesh.api.JdbcSourceRoleReview.Check check) {
        return new Check(check.id(), Status.valueOf(check.status().name()), check.evidence(), check.remedy(),
                check.details(), check.verificationSql());
    }

    private static Check observed(String id, Observation<?> observation, Boolean valid, String positive,
                                  String negative, String remedy) {
        if (observation.failure() != null) return unknown(id, observation.failure(), remedy);
        if (valid == null) return unknown(id, "METADATA_VALUE_UNAVAILABLE", remedy);
        return check(id, valid, positive, negative, remedy);
    }

    private static Check check(String id, boolean valid, String positive, String negative, String remedy) {
        return valid ? new Check(id, Status.VERIFIED, positive, null) : new Check(id, Status.FAILED, negative, remedy);
    }

    private static Check unknown(String id, String evidence, String remedy) {
        return new Check(id, Status.UNKNOWN, evidence, remedy);
    }

    private static Check notChecked(String id, String evidence, String remedy) {
        return new Check(id, Status.NOT_CHECKED, evidence, remedy);
    }

    private static Boolean bool(ResultSet row, int index) throws SQLException {
        boolean value = row.getBoolean(index);
        return row.wasNull() ? null : value;
    }

    private static Boolean equal(String expected, String actual) {
        return actual == null ? null : expected.equalsIgnoreCase(actual);
    }


    private static void validateScope(String scope) {
        if (scope != null && (scope.isBlank() || scope.length() > 256
                || scope.codePointCount(0, scope.length()) > 128 || scope.chars().anyMatch(Character::isISOControl))) {
            throw new IllegalArgumentException("CONNECTION_ROLE_SCOPE_INVALID");
        }
    }

    @FunctionalInterface
    private interface ReadRow<T> {
        T read(ResultSet row) throws SQLException;
    }

    private record Observation<T>(T value, String failure) {}

    private record Reader(String product, Connection connection, long deadline) implements JdbcSourceRoleReview.Reader {
        private Reader(String product, Connection connection) {
            this(product, connection, System.nanoTime() + BUDGET_NANOS);
        }

        @Override public <T> JdbcSourceRoleReview.Observation<T> one(String sql, JdbcSourceRoleReview.Row<T> mapper) {
            var observation = query(sql, mapper::read);
            return new JdbcSourceRoleReview.Observation<>(observation.value(), observation.failure());
        }

        private <T> Observation<T> query(String sql, ReadRow<T> mapper, String... parameters) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0 || Thread.currentThread().isInterrupted()) {
                return new Observation<>(null, "METADATA_DEADLINE_EXCEEDED");
            }
            try (var statement = connection.prepareStatement(sql)) {
                int timeout = (int) Math.min(2, TimeUnit.NANOSECONDS.toSeconds(remaining - 1) + 1);
                statement.setQueryTimeout(timeout);
                statement.setMaxRows(1);
                for (int i = 0; i < parameters.length; i++) statement.setString(i + 1, parameters[i]);
                try (var result = statement.executeQuery()) {
                    if (!result.next()) return new Observation<>(null, "METADATA_ROW_NOT_VISIBLE");
                    return new Observation<>(mapper.read(result), null);
                }
            } catch (SQLException failure) {
                return new Observation<>(null, safeError(failure));
            }
        }

        private String safeError(SQLException failure) {
            String state = failure.getSQLState();
            var provider = JdbcWorkspaces.find(product);
            String nativeCode = provider == null ? null : provider.roleFailure(failure);
            if (nativeCode != null) return nativeCode;
            if (failure instanceof SQLTimeoutException || "57014".equals(state) || "HYT00".equals(state)
                    || "HYT01".equals(state)) return "METADATA_DEADLINE_EXCEEDED";
            var review = JdbcConnectionReviews.find(product);
            String legacyFailure = review == null ? null : review.metadataFailure(product, failure);
            if ("METADATA_DEADLINE_EXCEEDED".equals(legacyFailure)) return legacyFailure;
            if ("42501".equals(state)) return "METADATA_ACCESS_DENIED";
            if (legacyFailure != null) return legacyFailure;
            if (state != null && state.startsWith("08")) return "METADATA_CONNECTION_UNAVAILABLE";
            return "METADATA_UNAVAILABLE";
        }
    }
}
