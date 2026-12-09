package io.github.rivomesh.api;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.function.Consumer;

/** Native admission fence and durable recovery of an offline destination replacement. */
public interface JdbcReaderAdmission {
    enum Decision { ORIGINAL, APPLIED }

    record Identity(String systemId, String database, long databaseOid, String owner, long ownerOid) {}

    record Request(Identity target, String operation, String previousOperation, String approvalSha256) {}

    record Result(Decision decision, boolean replay) {}

    @FunctionalInterface
    interface Connect { Connection open() throws SQLException; }

    @FunctionalInterface
    interface VerifyAndApply {
        /** Return after the exact original cut or the committed replacement receipt has been proved. */
        Decision resolve(Connection retained, boolean recovering) throws Exception;
    }

    void validateIdentity(Identity identity);

    Identity inspect(Connection target) throws SQLException;

    void review(Connection guard, Identity expected, String operation, String previousOperation) throws SQLException;

    default Result execute(Request request, Connect maintenance, Connect target, VerifyAndApply action,
                           long drainMillis) throws Exception {
        return execute(request, maintenance, target, action, drainMillis, recovering -> {}, pristine -> {});
    }

    Result execute(Request request, Connect maintenance, Connect target, VerifyAndApply action,
                   long drainMillis, Consumer<Boolean> authority, Consumer<Boolean> pristine) throws Exception;
}
