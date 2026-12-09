package io.github.rivomesh.oracle;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Identifies a supported Oracle PDB before opening a writer. */
final class OracleConnection {
    static final String DRIVER = "oracle.jdbc.OracleDriver";

    private OracleConnection() {}

    static boolean product(Connection c) throws SQLException {
        return "Oracle".equalsIgnoreCase(c.getMetaData().getDatabaseProductName());
    }

    static Map<String,String> check(Connection c) throws SQLException {
        var metadata = c.getMetaData();
        if (!product(c) || !Set.of(19,21,23).contains(metadata.getDatabaseMajorVersion()))
            throw new IllegalArgumentException("ORACLE_SINK_VERSION_UNSUPPORTED");
        List<String> identity = identity(c);
        String pdb = identity.get(1);
        if (pdb.isBlank() || pdb.equals("CDB$ROOT") || pdb.equals("PDB$SEED"))
            throw new IllegalArgumentException("ORACLE_SINK_PDB_REQUIRED");
        try (Statement query = c.createStatement();
             ResultSet row = query.executeQuery("SELECT VALUE FROM NLS_DATABASE_PARAMETERS WHERE PARAMETER='NLS_CHARACTERSET'")) {
            if (!row.next() || !"AL32UTF8".equals(row.getString(1)))
                throw new IllegalArgumentException("ORACLE_SINK_AL32UTF8_REQUIRED");
        }
        return Map.of("product","Oracle","pdb",pdb,"version",metadata.getDatabaseProductVersion());
    }

    static List<String> identity(Connection c) throws SQLException {
        try (Statement query = c.createStatement(); ResultSet row = query.executeQuery(
                "SELECT SYS_CONTEXT('USERENV','DB_UNIQUE_NAME'),SYS_CONTEXT('USERENV','CON_NAME') FROM DUAL")) {
            if (!row.next() || row.getString(1)==null || row.getString(2)==null)
                throw new SQLException("ORACLE_SINK_IDENTITY_UNAVAILABLE");
            return List.of(row.getString(1),row.getString(2));
        }
    }

}
