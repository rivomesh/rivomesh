package io.github.rivomesh.fidelity;

import java.sql.*;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import static io.github.rivomesh.fidelity.JdbcImage.Kind.*;

public final class HanaRows extends NativeRows {
    public HanaRows() {
        super("SAP_HANA", Set.of("HANA"),
            Set.of("TRANSACTIONAL_OUTBOX"),
            Map.ofEntries(
                Map.entry("INTEGER", INTEGER),
                Map.entry("SMALLDECIMAL", DECIMAL),
                Map.entry("NVARCHAR", TEXT),
                Map.entry("SECONDDATE", LOCAL)));
    }

    /** ngdbc reports SECONDDATE and SMALLDECIMAL as TIMESTAMP and DECIMAL.
     * Resolve only catalog-confirmed aliases for a full table in the current schema. */
    public Description inspectTable(Connection db, Scope scope, ResultSetMetaData meta,
                                    Map<String,String> evidence) throws SQLException {
        var types=new HashMap<String,String>();
        try (var q=db.prepareStatement("SELECT COLUMN_NAME, DATA_TYPE_NAME FROM SYS.TABLE_COLUMNS "
                + "WHERE SCHEMA_NAME=CURRENT_SCHEMA AND TABLE_NAME=?")) {
            q.setString(1,scope.stableResourceId());
            try (var rows=q.executeQuery()) {
                while (rows.next()) types.put(rows.getString(1),rows.getString(2));
            }
        }
        require(types.size()==meta.getColumnCount(),"CATALOG_WIDTH");
        return inspect(scope,meta,evidence,(m,i)->{
            String type=types.get(m.getColumnName(i));
            String driver=m.getColumnTypeName(i);
            require(driver.equals(type)
                    || ("SECONDDATE".equals(type) && driver.equals("TIMESTAMP") && m.getScale(i)==0)
                    || ("SMALLDECIMAL".equals(type) && driver.equals("DECIMAL")
                        && m.getPrecision(i)==16 && m.getScale(i)==0),"CATALOG_TYPE");
            return type;
        });
    }
}
