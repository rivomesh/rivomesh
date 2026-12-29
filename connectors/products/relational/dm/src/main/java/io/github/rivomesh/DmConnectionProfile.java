package io.github.rivomesh;

import io.github.rivomesh.api.JdbcVendorProfile;
import io.github.rivomesh.api.JdbcReceiptMigration;
import io.github.rivomesh.api.JdbcSqlTarget;
import io.github.rivomesh.cdc.DmTargetDialect;

import java.sql.*;
import java.util.*;

/** Native DM instance and durable session profile. */
public final class DmConnectionProfile implements JdbcVendorProfile, io.github.rivomesh.api.ReplicationProfile.RowChangeTarget {
    @Override public JdbcReceiptMigration receiptMigration() { return DmReceiptMigration.INSTANCE; }

    @Override public JdbcSqlTarget sqlTarget() { return DmTargetDialect.INSTANCE; }

    @Override public String product() { return "DM"; }
    @Override public String driver() { return "dm.jdbc.driver.DmDriver"; }
    @Override public String endpointPrefix() { return "jdbc:dm://"; }
    @Override public Map<String, String> checkWriter(Connection connection) throws SQLException { return check(connection); }

    @Override public String targetErrorCode(SQLException failure) {
        if (failure.getErrorCode() == -2106) {
            for (Class<?> type = failure.getClass(); type != SQLException.class; type = type.getSuperclass()) {
                if (type.getName().equals("dm.jdbc.driver.DMException")) return "TARGET_TABLE_MISSING_REBUILD_REQUIRED";
            }
        }
        return null;
    }

    public static boolean product(Connection c)throws SQLException{return "DM DBMS".equalsIgnoreCase(c.getMetaData().getDatabaseProductName());}
    public static Map<String,String> check(Connection c)throws SQLException{
        if(!product(c))throw new IllegalArgumentException("DM_PRODUCT_REQUIRED");
        String version=c.getMetaData().getDatabaseProductVersion(),role,status,commit;
        try(Statement sql=c.createStatement()){
            sql.setQueryTimeout(10);
            try(ResultSet r=sql.executeQuery("SELECT banner FROM v$version")){if(!r.next()||!r.getString(1).startsWith("DM Database Server"))throw new IllegalArgumentException("DM_PRODUCT_REQUIRED");}
            try(ResultSet r=sql.executeQuery("SELECT SF_GET_UNICODE_FLAG(),SF_GET_CASE_SENSITIVE_FLAG(),SF_GET_PARA_VALUE(1,'COMPATIBLE_MODE'),SF_GET_PARA_VALUE(2,'BLANK_PAD_MODE'),SF_GET_PARA_STRING_VALUE(1,'COMMIT_WRITE')")){
                if(!r.next())throw new SQLException("DM_PROFILE_UNAVAILABLE","0A000");commit=r.getString(5);validate(r.getInt(1),r.getInt(2),r.getInt(3),r.getInt(4),commit);
            }
            try(ResultSet r=sql.executeQuery("SELECT MODE$,STATUS$ FROM v$instance")){
                if(!r.next())throw new SQLException("DM_INSTANCE_UNAVAILABLE","08006");role=r.getString(1);status=r.getString(2);
                if(!Arrays.asList("NORMAL","PRIMARY").contains(role)||!"OPEN".equals(status))throw new SQLTransientConnectionException("DM_WRITABLE_PRIMARY_REQUIRED","08006");
            }
            sql.execute("ALTER SESSION SET TIME_ZONE='+00:00'");
            try(ResultSet r=sql.executeQuery("SELECT CASE WHEN CAST('' AS VARCHAR(10)) IS NULL THEN 1 ELSE 0 END")){
                if(!r.next()||r.getInt(1)!=0)throw new IllegalArgumentException("DM_EMPTY_STRING_SEMANTICS_UNSUPPORTED");
            }
        }
        Map<String,String> result=new LinkedHashMap<>();result.put("product","DM DBMS");result.put("version",version);result.put("compatibilityMode","0");result.put("encoding","UTF8");result.put("caseSensitive","1");result.put("blankPadMode","1");result.put("role",role);result.put("status",status);result.put("commitWrite",commit);return result;
    }
    static void validate(int encoding,int sensitive,int mode,int blank,String commit){
        if(encoding!=1)throw new IllegalArgumentException("DM_UTF8_REQUIRED");
        if(sensitive!=1)throw new IllegalArgumentException("DM_CASE_SENSITIVE_REQUIRED");
        if(mode!=0)throw new IllegalArgumentException("DM_NATIVE_MODE_REQUIRED");
        if(blank!=1)throw new IllegalArgumentException("DM_BLANK_PAD_MODE_REQUIRED");
        if(commit==null||!commit.replace(" ","").toUpperCase(Locale.ROOT).matches("(IMMEDIATE|BATCH),WAIT"))throw new IllegalArgumentException("DM_DURABLE_COMMIT_REQUIRED");
    }
}
