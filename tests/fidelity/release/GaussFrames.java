package io.github.rivomesh;

import io.github.rivomesh.cdc.Change;
import java.sql.Connection;
import java.util.List;
import java.util.Map;

/** Development fixture only. Use the real source catalog, but supply a recorded-format text tuple. */
public final class GaussFrames {
    public static Change decode(Connection source, boolean centralizedB, String xid, String frame) throws Exception {
        String oid;
        try (var q = source.createStatement();
             var r = q.executeQuery("SELECT 'fdsample.fd_origin'::regclass::oid::text")) {
            if (!r.next()) throw new AssertionError();
            oid = r.getString(1);
        }
        var table = GaussDbTableCatalog.describe(source, "fdsample", "fd_origin", oid,
                "GAUSSDB", "origin", true);
        if (!centralizedB) return GaussDbNativeImage.decode(table, xid, frame);
        var tx = new GaussDbSqlDecoding.Transaction(xid, 32, List.of(GaussDbTextDecoding.change(frame)));
        return GaussDbCdcSource.projectChanges(tx, Map.of("fdsample.fd_origin", table), xid,
                GaussDbCdcSource.TupleProfile.CENTRALIZED_B).getFirst();
    }
}
