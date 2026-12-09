package io.github.rivomesh.cdc;

import io.github.rivomesh.PostgresqlTargetProtocol;
import io.github.rivomesh.api.JdbcReaderAdmission;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/** Reader admission for a dedicated PostgreSQL 17 database during an offline replacement. */
final class PostgresRekeyAdmission implements JdbcReaderAdmission {
    static final PostgresRekeyAdmission INSTANCE = new PostgresRekeyAdmission();
    private static final String MAINTENANCE_DATABASE = "postgres";
    private static final String SCHEMA = "_rivomesh_rekey";
    private static final String LEDGER = SCHEMA + ".operations";
    private static final int LOCK_DOMAIN = 0x524d_4b59;

    private record Database(Identity identity, boolean acceptsConnections, boolean publicConnect, boolean supportedAcl) {}
    private record Entry(String operation, String approval, boolean publicConnect, Decision decision) {}

    private PostgresRekeyAdmission() {}

    @Override
    public void validateIdentity(Identity identity) {
        PostgresqlTargetProtocol.quote(identity.database());
        PostgresqlTargetProtocol.quote(identity.owner());
        if (MAINTENANCE_DATABASE.equals(identity.database()) || identity.systemId() == null
                || !identity.systemId().matches("-?[0-9]{1,20}")
                || !oid(identity.databaseOid()) || !oid(identity.ownerOid())) throw refused("IDENTITY_CHANGED");
    }

    @Override
    public Identity inspect(Connection target) throws SQLException {
        String name = text(target, "SELECT current_database()");
        requireSession(target, name);
        return database(target, name).identity();
    }

    @Override
    public void review(Connection guard, Identity expected, String operation, String previousOperation) throws SQLException {
        requireOperation(operation, previousOperation);
        validateIdentity(expected);
        requireSession(guard, MAINTENANCE_DATABASE);
        var current = database(guard, expected.database());
        requireIdentity(expected, current);
        requireOpen(current, current.publicConnect());
        requireLedgerSchema(guard);
        Entry recorded = null;
        if (flag(guard, "SELECT pg_catalog.to_regclass(?) IS NOT NULL", LEDGER)) {
            requireLedger(guard);
            recorded = entry(guard, expected);
        }
        if (recorded != null && recorded.decision() == null) throw refused("ANOTHER_OPERATION_PENDING");
        if (!java.util.Objects.equals(previousOperation, recorded == null ? null : recorded.operation()))
            throw refused("PREVIOUS_OPERATION_CHANGED");
    }

    @Override
    public Result execute(Request request, Connect maintenance, Connect target, VerifyAndApply action,
                          long drainMillis, Consumer<Boolean> authority, Consumer<Boolean> pristine) throws Exception {
        if (request.target() == null || request.approvalSha256() == null
                || !request.approvalSha256().matches("[a-f0-9]{64}")) throw refused("REQUEST_INVALID");
        requireOperation(request.operation(), request.previousOperation());
        validateIdentity(request.target());
        if (drainMillis < 1 || drainMillis > 30_000) throw new IllegalArgumentException("REKEY_DRAIN_TIMEOUT_INVALID");
        try (var guard = maintenance.open()) {
            var expected = request.target();
            requireSession(guard, MAINTENANCE_DATABASE);
            requireIdentity(expected, database(guard, expected.database()));
            if (!flag(guard, "SELECT pg_catalog.pg_try_advisory_lock(?,?)", LOCK_DOMAIN, (int) expected.databaseOid()))
                throw refused("ALREADY_RUNNING");
            var observed = database(guard, expected.database());
            requireIdentity(expected, observed);
            requireLedgerSchema(guard);
            boolean initialized=flag(guard,"SELECT pg_catalog.to_regclass(?) IS NOT NULL",LEDGER);
            if(initialized)requireLedger(guard);
            var recorded = initialized?entry(guard, expected):null;
            boolean recovering = recorded != null && recorded.operation().equals(request.operation());
            if (recovering && !recorded.approval().equals(request.approvalSha256())) throw refused("APPROVAL_CHANGED");
            if (recorded != null && !recovering && recorded.decision() == null) throw refused("ANOTHER_OPERATION_PENDING");
            if (!recovering && !java.util.Objects.equals(request.previousOperation(), recorded == null ? null : recorded.operation()))
                throw refused("PREVIOUS_OPERATION_CHANGED");
            pristine.accept(!recovering);
            authority.accept(recovering);
            if(!initialized)prepareLedger(guard);
            if (recovering && recorded.decision() != null) {
                requireOpen(observed, recorded.publicConnect());
                return new Result(recorded.decision(), true);
            }
            if (recovering) {
                requireFencedAcl(guard, expected);
                // Only the dedicated owner can reconnect while the ordinary CONNECT grant stays revoked.
                if (!observed.acceptsConnections()) transaction(guard, () -> {
                    authority.accept(true);
                    requireFencedAcl(guard, expected);
                    setAdmission(guard, expected, true);
                });
            } else {
                requireOpen(observed, observed.publicConnect());
                requireNoPreparedTransactions(guard, expected);
            }

            try (var retained = target.open()) {
                requireSession(retained, expected.database());
                requireIdentity(expected, database(retained, expected.database()));
                int pid = Integer.parseInt(text(retained, "SELECT pg_catalog.pg_backend_pid()"));
                boolean reconnectPublic = recovering ? recorded.publicConnect() : observed.publicConnect();
                pristine.accept(false);
                transaction(guard, () -> {
                    authority.accept(recovering);
                    if (!recovering) {
                        if (reconnectPublic) changePublicConnect(guard, expected, false);
                        saveFence(guard, request, reconnectPublic);
                    }
                    requireFencedAcl(guard, expected);
                    setAdmission(guard, expected, false);
                });
                waitForDrain(guard, expected, pid, drainMillis);
                authority.accept(recovering);
                Decision decision = action.resolve(retained, recovering);
                if (decision == null || !retained.getAutoCommit()) throw refused("OUTCOME_UNCONFIRMED");
                waitForDrain(guard, expected, pid, drainMillis);
                transaction(guard, () -> {
                    authority.accept(recovering);
                    if (requireFencedAcl(guard, expected).acceptsConnections()) throw refused("ADMISSION_CHANGED");
                    if (setOutcome(guard, request, decision) != 1) throw refused("OUTCOME_UNCONFIRMED");
                    if (reconnectPublic) changePublicConnect(guard, expected, true);
                    setAdmission(guard, expected, true);
                    requireOpen(database(guard, expected.database()), reconnectPublic);
                });
                return new Result(decision, false);
            }
        }
    }

    private Database database(Connection connection, String name) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT ctrl.system_identifier::text,d.datname,d.oid::bigint,pg_catalog.pg_get_userbyid(d.datdba),
                       d.datdba::bigint,d.datallowconn,
                       EXISTS (SELECT FROM pg_catalog.aclexplode(COALESCE(d.datacl,pg_catalog.acldefault('d',d.datdba)))
                                WHERE grantee=0 AND privilege_type='CONNECT'),
                       NOT EXISTS (
                           WITH actual AS (SELECT * FROM pg_catalog.aclexplode(COALESCE(d.datacl,pg_catalog.acldefault('d',d.datdba)))),
                                standard AS (SELECT * FROM pg_catalog.aclexplode(pg_catalog.acldefault('d',d.datdba)))
                           (SELECT * FROM actual EXCEPT SELECT * FROM standard)
                           UNION ALL
                           (SELECT * FROM standard WHERE grantee<>0 OR privilege_type<>'CONNECT' EXCEPT SELECT * FROM actual)
                       )
                FROM pg_catalog.pg_database d CROSS JOIN pg_catalog.pg_control_system() ctrl
                WHERE d.datname=? AND NOT d.datistemplate AND d.datdba=(SELECT oid FROM pg_catalog.pg_roles WHERE rolname=current_user)
                """)) {
            query.setQueryTimeout(5);
            query.setString(1, name);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw refused("IDENTITY_CHANGED");
                var identity = new Identity(rows.getString(1), rows.getString(2), rows.getLong(3),
                        rows.getString(4), rows.getLong(5));
                validateIdentity(identity);
                return new Database(identity, rows.getBoolean(6), rows.getBoolean(7), rows.getBoolean(8));
            }
        }
    }

    private static void requireSession(Connection connection, String database) throws SQLException {
        if (!connection.getAutoCommit() || !flag(connection, """
                SELECT current_database()=? AND current_user=session_user AND NOT pg_catalog.pg_is_in_recovery()
                  AND pg_catalog.current_setting('server_version_num')::int BETWEEN 170000 AND 179999
                  AND pg_catalog.current_setting('fsync')='on' AND pg_catalog.current_setting('full_page_writes')='on'
                  AND pg_catalog.current_setting('track_activities')='on' AND NOT EXISTS (SELECT FROM pg_catalog.pg_stat_replication)
                  AND EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname=current_user AND NOT rolsuper AND NOT rolreplication)
                """, database)) throw refused("SESSION_UNSUPPORTED");
    }

    private static void prepareLedger(Connection guard) throws SQLException {
        requireLedgerSchema(guard);
        try (var ddl = guard.createStatement()) {
            ddl.setQueryTimeout(5);
            ddl.execute("CREATE TABLE IF NOT EXISTS " + LEDGER + """
                     (database_oid bigint PRIMARY KEY, database_name text NOT NULL, system_id text NOT NULL,
                      owner_oid bigint NOT NULL, operation varchar(128) NOT NULL, approval varchar(64) NOT NULL,
                      public_connect boolean NOT NULL, outcome varchar(16))
                    """);
        }
        requireLedger(guard);
    }

    private static void requireLedgerSchema(Connection guard) throws SQLException {
        if (!flag(guard, """
                SELECT EXISTS(SELECT FROM pg_catalog.pg_namespace n JOIN pg_catalog.pg_roles r ON r.oid=n.nspowner
                             WHERE n.nspname=? AND r.rolname=current_user AND n.nspacl IS NULL)
                """, SCHEMA)) throw refused("MAINTENANCE_SCHEMA_REQUIRED");
    }

    private static void requireLedger(Connection guard) throws SQLException {
        if (!flag(guard, """
                SELECT EXISTS(SELECT FROM pg_catalog.pg_class c JOIN pg_catalog.pg_roles r ON r.oid=c.relowner
                    WHERE c.oid=pg_catalog.to_regclass(?) AND r.rolname=current_user AND c.relkind='r'
                      AND c.relpersistence='p' AND c.relacl IS NULL AND NOT (c.relrowsecurity OR c.relhasrules OR c.relhastriggers))
                """, LEDGER)) throw refused("LEDGER_INVALID");
    }

    private static Entry entry(Connection guard, Identity expected) throws SQLException {
        try (var query = guard.prepareStatement("SELECT database_name,system_id,owner_oid,operation,approval,public_connect,outcome"
                + " FROM " + LEDGER + " WHERE database_oid=?")) {
            query.setQueryTimeout(5);
            query.setLong(1, expected.databaseOid());
            try (var rows = query.executeQuery()) {
                if (!rows.next()) return null;
                if (!expected.database().equals(rows.getString(1)) || !expected.systemId().equals(rows.getString(2))
                        || expected.ownerOid()!=rows.getLong(3)) throw refused("IDENTITY_CHANGED");
                String outcome = rows.getString(7);
                return new Entry(rows.getString(4), rows.getString(5), rows.getBoolean(6),
                        outcome == null ? null : Decision.valueOf(outcome));
            }
        }
    }

    private static void saveFence(Connection guard, Request request, boolean publicConnect) throws SQLException {
        var expected = request.target();
        if (PostgresTargetMaintenance.execute(guard, "INSERT INTO " + LEDGER + " AS current VALUES (?,?,?,?,?,?,?,NULL) "
                + "ON CONFLICT (database_oid) DO UPDATE SET operation=EXCLUDED.operation,approval=EXCLUDED.approval,"
                + "public_connect=EXCLUDED.public_connect,outcome=NULL WHERE current.outcome IS NOT NULL",
                expected.databaseOid(), expected.database(), expected.systemId(), expected.ownerOid(), request.operation(),
                request.approvalSha256(), publicConnect) != 1) throw refused("ANOTHER_OPERATION_PENDING");
    }

    private static int setOutcome(Connection guard, Request request, Decision decision) throws SQLException {
        return PostgresTargetMaintenance.execute(guard, "UPDATE " + LEDGER + " SET outcome=? WHERE database_oid=? AND operation=? AND approval=? AND outcome IS NULL",
                decision.name(), request.target().databaseOid(), request.operation(), request.approvalSha256());
    }

    private static void requireIdentity(Identity expected, Database observed) {
        if (!expected.equals(observed.identity())) throw refused("IDENTITY_CHANGED");
    }

    private static void requireOpen(Database observed, boolean publicConnect) {
        if (!observed.acceptsConnections() || !observed.supportedAcl() || observed.publicConnect()!=publicConnect)
            throw refused("ADMISSION_CHANGED");
    }

    private Database requireFencedAcl(Connection guard, Identity expected) throws SQLException {
        var current = database(guard, expected.database());
        requireIdentity(expected, current);
        if (!current.supportedAcl() || current.publicConnect() || flag(guard, """
                SELECT EXISTS(SELECT FROM pg_catalog.pg_roles r WHERE r.rolcanlogin AND NOT r.rolsuper AND r.oid<>?::oid
                     AND (pg_catalog.has_database_privilege(r.oid,?::oid,'CONNECT') OR pg_catalog.pg_has_role(r.oid,?::oid,'MEMBER')))
                """, expected.ownerOid(), expected.databaseOid(), expected.ownerOid())) throw refused("ADMISSION_CHANGED");
        return current;
    }

    private static void requireNoPreparedTransactions(Connection guard, Identity expected) throws SQLException {
        if (flag(guard, "SELECT EXISTS(SELECT FROM pg_catalog.pg_prepared_xacts WHERE database=?)", expected.database()))
            throw refused("PREPARED_TRANSACTION_PRESENT");
    }

    private void waitForDrain(Connection guard, Identity expected, int retainedPid, long drainMillis) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(drainMillis);
        do {
            if (requireFencedAcl(guard, expected).acceptsConnections()) throw refused("ADMISSION_CHANGED");
            // Startup takes this object lock before checking admission and releases it only after registering activity.
            boolean starting = flag(guard, """
                    SELECT EXISTS(SELECT FROM pg_catalog.pg_locks WHERE locktype='object' AND database=0
                        AND classid='pg_catalog.pg_database'::regclass AND objid=?::oid AND pid<>?)
                    """, expected.databaseOid(), retainedPid);
            boolean drained = flag(guard, """
                    SELECT EXISTS(SELECT FROM pg_catalog.pg_stat_activity WHERE datid=?::oid AND pid=?)
                        AND NOT EXISTS (SELECT FROM pg_catalog.pg_stat_activity WHERE datid=?::oid AND pid<>?)
                        AND NOT EXISTS (SELECT FROM pg_catalog.pg_prepared_xacts WHERE database=?)
                    """, expected.databaseOid(), retainedPid, expected.databaseOid(), retainedPid, expected.database());
            if (!starting && drained) return;
            Thread.sleep(75);
        } while (System.nanoTime() < deadline);
        throw refused("DRAIN_REQUIRED");
    }

    private static void changePublicConnect(Connection guard, Identity expected, boolean allow) throws SQLException {
        try (var sql = guard.createStatement()) {
            sql.execute((allow ? "GRANT CONNECT ON DATABASE " : "REVOKE CONNECT ON DATABASE ")
                    + PostgresqlTargetProtocol.quote(expected.database()) + (allow ? " TO PUBLIC" : " FROM PUBLIC"));
        }
    }

    private static void setAdmission(Connection guard, Identity expected, boolean allow) throws SQLException {
        try (var sql = guard.createStatement()) {
            sql.execute("ALTER DATABASE " + PostgresqlTargetProtocol.quote(expected.database()) + " ALLOW_CONNECTIONS " + allow);
        }
    }

    @FunctionalInterface private interface SqlAction { void run() throws SQLException; }

    private static void transaction(Connection guard, SqlAction action) throws SQLException {
        guard.setAutoCommit(false);
        try (var sql = guard.createStatement()) {
            sql.execute("SET LOCAL synchronous_commit=on");
            sql.execute("SET LOCAL lock_timeout='2s'");
            sql.execute("SET LOCAL statement_timeout='5s'");
            action.run();
            guard.commit();
        }
        guard.setAutoCommit(true);
    }

    private static boolean flag(Connection connection, String sql, Object... args) throws SQLException {
        return scalar(connection, sql, rows -> rows.getBoolean(1), args);
    }

    private static String text(Connection connection, String sql, Object... args) throws SQLException {
        return scalar(connection, sql, rows -> rows.getString(1), args);
    }

    @FunctionalInterface private interface ReadScalar<T> { T read(java.sql.ResultSet rows) throws SQLException; }

    private static <T> T scalar(Connection connection, String sql, ReadScalar<T> result, Object... args) throws SQLException {
        try (var query = connection.prepareStatement(sql)) {
            query.setQueryTimeout(5);
            for (int index=0; index<args.length; index++) query.setObject(index+1, args[index]);
            try (var rows = query.executeQuery()) {
                if (!rows.next()) throw refused("EVIDENCE_MISSING");
                return result.read(rows);
            }
        }
    }

    private static boolean oid(long value) { return value > 0 && value <= 0xffff_ffffL; }
    private static boolean operationId(String value) { return value != null && value.matches("[A-Za-z0-9_-]{1,128}"); }
    private static void requireOperation(String operation, String previousOperation) {
        if (!operationId(operation) || (previousOperation != null && !operationId(previousOperation)) || operation.equals(previousOperation))
            throw refused("REQUEST_INVALID");
    }

    private static IllegalStateException refused(String reason) {
        return new IllegalStateException("POSTGRES_REKEY_" + reason);
    }
}
