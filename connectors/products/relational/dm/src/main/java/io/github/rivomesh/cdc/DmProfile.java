package io.github.rivomesh.cdc;

import io.github.rivomesh.DmConnectionProfile;

import java.sql.*;
import java.util.*;

/** Native DM profile. No global compatibility, durability or instance-role changes. */
public final class DmProfile {
    private DmProfile(){}
    public static boolean product(Connection c)throws SQLException{return "DM DBMS".equalsIgnoreCase(c.getMetaData().getDatabaseProductName());}
    public static Map<String,String> check(Connection c)throws SQLException {
        return DmConnectionProfile.check(c);
    }
    public static boolean schemaExists(Connection c,String schema)throws SQLException{
        try(ResultSet r=c.getMetaData().getSchemas()){while(r.next())if(schema.equals(r.getString("TABLE_SCHEM")))return true;return false;}
    }
    public static boolean tableExists(Connection c,String schema,String table)throws SQLException{
        try(ResultSet r=c.getMetaData().getTables(null,schema,table,new String[]{"TABLE"})){while(r.next())if(schema.equals(r.getString("TABLE_SCHEM"))&&table.equals(r.getString("TABLE_NAME")))return true;return false;}
    }
    public static boolean missingTable(SQLException failure) {
        return failure.getErrorCode() == -2106 && "22000".equals(failure.getSQLState());
    }
    public static boolean unique(SQLException failure){return failure.getErrorCode()==-6602;}
    public static long characterCapacity(Connection c,String schema,String table,String column)throws SQLException{
        try(PreparedStatement p=c.prepareStatement("SELECT DATA_LENGTH,CHAR_USED,CHAR_LENGTH FROM ALL_TAB_COLUMNS WHERE OWNER=? AND TABLE_NAME=? AND COLUMN_NAME=?")){
            p.setString(1,schema);p.setString(2,table);p.setString(3,column);try(ResultSet r=p.executeQuery()){
                if(!r.next())throw new SQLException("DM_COLUMN_DIRECTORY_UNAVAILABLE","0A000");return "C".equals(r.getString(2))?r.getLong(3):r.getLong(1)/4;
            }
        }
    }
}
