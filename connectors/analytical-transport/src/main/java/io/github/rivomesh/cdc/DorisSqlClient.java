package io.github.rivomesh.cdc;

import io.github.rivomesh.SyncFailure;
import java.sql.*;
import java.util.*;

/** Bounded metadata/DDL boundary; Doris is not treated as a transactional MySQL sink. */
public final class DorisSqlClient implements AutoCloseable {
    private final String url,username,password;
    private final int timeout;
    private Connection connection;
    public DorisSqlClient(String url,String username,String password,int timeoutMillis){
        if(url==null||!url.startsWith("jdbc:mysql://")||username==null||username.isEmpty()||timeoutMillis<100||timeoutMillis>120000)throw new IllegalArgumentException("DORIS_SQL_CONFIG_INVALID");this.url=boundedUrl(url,timeoutMillis);this.username=username;this.password=password;timeout=Math.max(1,(timeoutMillis+999)/1000);
    }
    private static String boundedUrl(String value,int millis){
        try{java.net.URI uri=java.net.URI.create(value.substring(5));if(!"mysql".equals(uri.getScheme())||uri.getHost()==null||uri.getUserInfo()!=null||uri.getFragment()!=null)throw new IllegalArgumentException();List<String> options=new ArrayList<>();if(uri.getRawQuery()!=null)for(String option:uri.getRawQuery().split("&")){String name=java.net.URLDecoder.decode(option.split("=",2)[0],"UTF-8");if(!name.equalsIgnoreCase("connectTimeout")&&!name.equalsIgnoreCase("socketTimeout")&&!name.equalsIgnoreCase("enableQueryTimeouts")&&!name.equalsIgnoreCase("useServerPrepStmts")&&!name.equalsIgnoreCase("emulateUnsupportedPstmts"))options.add(option);}options.add("connectTimeout="+Math.min(5000,millis));options.add("socketTimeout="+millis);options.add("enableQueryTimeouts=false");options.add("useServerPrepStmts=true");options.add("emulateUnsupportedPstmts=false");return (value.indexOf('?')<0?value:value.substring(0,value.indexOf('?')))+"?"+String.join("&",options);}catch(Exception invalid){throw new IllegalArgumentException("DORIS_SQL_URL_INVALID");}
    }
    private Connection connection()throws Exception{if(connection==null||connection.isClosed()){Properties credentials=new Properties();credentials.setProperty("user",username);if(password!=null)credentials.setProperty("password",password);
        connection=new com.mysql.cj.jdbc.Driver().connect(url,credentials);
        if(connection==null)throw new SQLException("DRIVER_URL_MISMATCH","08001");try(Statement sql=connection.createStatement()){sql.setQueryTimeout(timeout);sql.execute("SET enable_decimal256=true");}}return connection;}
    private static final String PREPARED_READ_REPLAN_ERROR = "errCode = 2, detailMessage = "
            + "Cannot read field \"originStmt\" because the return value of "
            + "\"org.apache.doris.analysis.StatementBase.getOrigStmt()\" is null";

    static SyncFailure classified(SQLException error) {
        return classified(error, false);
    }

    static SyncFailure classified(SQLException error, boolean preparedRead) {
        String state = error.getSQLState();
        String message = error.getMessage();
        boolean affectedFrontend = "HY000".equals(state) && error.getErrorCode() == 1105
                && message != null && message.length() <= 8192;
        // Doris 4.1.3 can fail to replan a server-prepared read while the backend set changes.
        boolean unavailable = affectedFrontend
                && (message.trim().startsWith("errCode = 2, detailMessage = No backend available as scan node")
                    || preparedRead && PREPARED_READ_REPLAN_ERROR.equals(message.trim()));
        boolean retry = unavailable || state != null && (state.startsWith("08") || state.startsWith("40"))
                || error.getErrorCode() == 1205 || error.getErrorCode() == 1213;
        return new SyncFailure(retry ? "DORIS_SQL_CONNECTION_RETRY" : "DORIS_SQL_REJECTED",
                "DORIS_SQL", retry, "DORIS_SQL", error, null, 0, null);
    }
    public List<Map<String,String>> query(String statement,String... parameters)throws Exception{
        try(Statement sql=parameters.length==0?connection().createStatement():connection().prepareStatement(statement)){
            sql.setQueryTimeout(timeout);sql.setMaxRows(10001);
            if(parameters.length>0)for(int i=0;i<parameters.length;i++)((PreparedStatement)sql).setString(i+1,parameters[i]);
            try(ResultSet rows=parameters.length==0?sql.executeQuery(statement):((PreparedStatement)sql).executeQuery()){
                ResultSetMetaData meta=rows.getMetaData();List<Map<String,String>> result=new ArrayList<>();long bytes=0;
                while(rows.next()){if(result.size()==10000)throw new IllegalStateException("DORIS_CATALOG_LIMIT");Map<String,String> row=new TreeMap<>(String.CASE_INSENSITIVE_ORDER);for(int column=1;column<=meta.getColumnCount();column++){String value=rows.getString(column);bytes+=value==null?0:value.length()*2L;if(bytes>16*1024*1024)throw new IllegalStateException("DORIS_CATALOG_LIMIT");row.put(meta.getColumnLabel(column),value);}result.add(row);}return result;
            }
        }catch(SQLException failure){close();throw classified(failure, parameters.length>0);}
    }
    public void execute(String statement)throws Exception{try(Statement sql=connection().createStatement()){sql.setQueryTimeout(timeout);sql.execute(statement);}catch(SQLException failure){close();throw classified(failure);}}
    @Override public void close(){if(connection!=null)try{connection.close();}catch(SQLException ignored){}finally{connection=null;}}
}
