package io.github.rivomesh.platform;

import io.github.rivomesh.Model;

import java.io.IOException;
import java.security.GeneralSecurityException;
import java.security.KeyPair;

/** Keeps detail readable only by the ingress request that owns the ephemeral private key. */
record RatisAuditSqlReply(String payload, String wrappedKey) {
    static RatisAuditSqlReply seal(WorkspaceSqlDetail detail, WorkspaceSqlDetail.Origin origin, String recipient)
            throws IOException, GeneralSecurityException {
        var value = RatisReplyRecipient.Sealed.seal("ratis-audit-sql", origin.hash(),
                Model.JSON.writeValueAsString(detail), recipient);
        return new RatisAuditSqlReply(value.payload(), value.wrappedKey());
    }

    WorkspaceSqlDetail open(WorkspaceSqlDetail.Origin origin, KeyPair recipient) throws IOException, GeneralSecurityException {
        var value = new RatisReplyRecipient.Sealed(payload, wrappedKey);
        return Model.JSON.readValue(value.open("ratis-audit-sql", origin.hash(), recipient), WorkspaceSqlDetail.class);
    }
}
