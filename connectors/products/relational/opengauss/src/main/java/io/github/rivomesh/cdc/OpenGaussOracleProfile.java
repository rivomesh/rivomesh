package io.github.rivomesh.cdc;

import io.github.rivomesh.api.JdbcTargetPairing;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Set;

/** The native openGauss A-mode projection for Oracle values and row identity. */
public final class OpenGaussOracleProfile implements JdbcTargetPairing {
    @Override public String sourceProduct() { return "ORACLE"; }

    @Override public Set<String> targetProducts() { return Set.of("GAUSS", "OPENGAUSS", "GAUSSDB"); }

    @Override public String checkConnection(Connection connection) throws SQLException { return check(connection); }

    @Override public String columnCollation(TableSchema table, TableSchema.Column column) {
        return textKey(table, column) ? " COLLATE pg_catalog.\"C\"" : "";
    }


    public static String check(Connection connection)throws SQLException{
        String error="OPENGAUSS_ORACLE_MODE_A_REQUIRED";
        try(Statement statement=connection.createStatement()){
            String version;
            try(ResultSet rows=statement.executeQuery("SELECT version()")){
                if(!rows.next()||(version=rows.getString(1))==null||!GaussServerIdentity.isOpenGauss(version))
                    throw new IllegalStateException(error);
            }
            try(ResultSet rows=statement.executeQuery("SHOW sql_compatibility")){
                if(!rows.next()||!"A".equals(rows.getString(1)))throw new IllegalStateException(error);
            }
            return version;
        }
    }

    static boolean textKey(TableSchema table,TableSchema.Column column){
        return "ORACLE".equals(table.sourceEngine)&&column.type==TableSchema.Type.STRING&&table.primaryKey.contains(column.name);
    }

    @Override public void checkTable(Connection connection, String schema, String relation, TableSchema table) throws SQLException {
        String query="SELECT 1 FROM pg_catalog.pg_attribute a "
                +"JOIN pg_catalog.pg_class t ON t.oid=a.attrelid "
                +"JOIN pg_catalog.pg_namespace s ON s.oid=t.relnamespace "
                +"JOIN pg_catalog.pg_collation c ON c.oid=a.attcollation "
                +"JOIN pg_catalog.pg_namespace cs ON cs.oid=c.collnamespace "
                +"WHERE s.nspname=? AND t.relname=? AND a.attname=? "
                +"AND a.atttypid='pg_catalog.varchar'::regtype "
                +"AND c.collname='C' AND cs.nspname='pg_catalog'";
        try(PreparedStatement statement=connection.prepareStatement(query)){
            statement.setString(1,schema);
            statement.setString(2,table.name);
            for(TableSchema.Column column:table.columns){
                if(!textKey(table,column))continue;
                statement.setString(3,column.name);
                try(ResultSet rows=statement.executeQuery()){
                    if(!rows.next())throw new IllegalStateException("OPENGAUSS_ORACLE_TEXT_KEY_COLLATION_REQUIRES_PLAN");
                }
            }
        }
    }
}
