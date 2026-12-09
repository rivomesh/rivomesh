package io.github.rivomesh.cdc;

import io.github.rivomesh.api.JdbcTargetPairing;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;
import java.util.Set;

public final class OracleMysqlTargetPairing implements JdbcTargetPairing {
    @Override public String sourceProduct() { return "ORACLE"; }

    @Override public Set<String> targetProducts() {
        return Set.of("MYSQL", "POLARDB", "MARIADB", "PERCONA_SERVER", "TIDB", "OCEANBASE");
    }

    @Override public void validateProjection(TableSchema table) {
        for (var column : table.columns) {
            if (column.type == TableSchema.Type.DECIMAL && column.scale > 30)
                throw new IllegalArgumentException("ORACLE_MYSQL_DECIMAL_SCALE_UNSUPPORTED");
        }
    }

    @Override public String tableCollation() { return "utf8mb4_0900_bin"; }

    @Override public Boolean columnMatches(TableSchema.Column column, ResultSetMetaData metadata, int index)
            throws SQLException {
        return "RAW".equals(column.sourceType)
                ? metadata.getColumnType(index) == Types.VARBINARY && metadata.getPrecision(index) >= column.length
                : null;
    }

    @Override public void checkTable(Connection c, String namespace, String relation, TableSchema table) throws SQLException {
        String query="SELECT DATA_TYPE,COLLATION_NAME FROM information_schema.COLUMNS "
                +"WHERE TABLE_SCHEMA=? AND TABLE_NAME=? AND COLUMN_NAME=?";
        try(PreparedStatement column=c.prepareStatement(query)){
            column.setString(1,namespace);
            column.setString(2,relation);
            for(String key:table.primaryKey){
                TableSchema.Column definition=table.columns.get(table.column(key));
                if(definition.type!=TableSchema.Type.STRING)continue;
                column.setString(3,key);
                try(ResultSet rows=column.executeQuery()){
                    if(!rows.next()||!"varchar".equalsIgnoreCase(rows.getString(1))
                            ||!"utf8mb4_0900_bin".equalsIgnoreCase(rows.getString(2)))
                        throw new IllegalStateException("ORACLE_MYSQL_TEXT_KEY_COLLATION_REQUIRES_PLAN");
                }
            }
        }
    }
}
