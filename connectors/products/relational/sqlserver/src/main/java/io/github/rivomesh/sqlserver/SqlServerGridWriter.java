package io.github.rivomesh.sqlserver;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.RestrictedJdbcQueryProvider.Endpoint;
import io.github.rivomesh.api.RestrictedJdbcQueryProvider.Transport;
import io.github.rivomesh.JdbcGridWriter;
import io.github.rivomesh.JdbcGridPlan;
import java.math.BigDecimal;
import java.sql.*;
import java.util.*;

public final class SqlServerGridWriter extends JdbcGridWriter<SqlServerGrid.Source> {
    @Override public String product(){return "SQLSERVER";}
    @Override protected JdbcGridPlan planner(){return new SqlServerGridPlan();}
    @Override protected Connection open(Endpoint endpoint,Transport transport)throws SQLException{
        return new SqlServerRestrictedQueryProvider().open(endpoint,transport);
    }
    @Override protected void begin(Connection db,Endpoint endpoint,Table table,Identity identity)throws SQLException{
        if(!endpoint.database().equals(db.getCatalog()))throw new Rejection("WORKSPACE_WRITE_DESTINATION_CHANGED");
        db.setAutoCommit(false);
        try(var lock=db.createStatement()){
            lock.setQueryTimeout(4);
            lock.execute("SET XACT_ABORT ON; SET ANSI_WARNINGS ON; SET LOCK_TIMEOUT 2000");
            verify(db,table,identity);
            lock.executeQuery("SELECT TOP (1) 1 FROM "+SqlServerGrid.target(table.schema(),table.name())
                    +" WITH (TABLOCKX,HOLDLOCK) OPTION (EXPAND VIEWS)").close();
        }
    }
    @Override protected SqlServerGrid.Source verify(Connection db,Table table,Identity identity)throws SQLException{
        var source=SqlServerGrid.describe(db,table.schema(),table.name());
        var names=new HashSet<>(table.fields().keySet());
        names.add(table.key());
        if(identity==null || source==null || !identity.equals(source.identity()) || !table.key().equals(source.key())
                || !source.fields().keySet().equals(names))throw new Rejection("WORKSPACE_WRITE_DESTINATION_CHANGED");
        return source;
    }

    @Override protected void bind(PreparedStatement st,SqlServerGrid.Source source,JdbcGridPlan.Parameter p,
                                  JsonNode value,List<Parameter> params)throws SQLException{
        var field=source.fields().get(p.name());
        boolean integer=field.type().equals("bigint");
        String raw=value.isNull()?null:value.asText();
        params.add(new Parameter(integer?Type.BIGINT:Type.TEXT,raw));
        int i=params.size();
        if(raw==null)st.setNull(i,integer?Types.BIGINT:Types.NVARCHAR);
        else if(integer && value.isIntegralNumber() && value.canConvertToLong())st.setLong(i,value.longValue());
        else if(!integer && value.isTextual()){
            if(!p.original() && !field.type().equals("nvarchar")){
                if(!raw.matches("-?[0-9]{1,38}(\\.[0-9]{1,38})?"))throw new SQLException("Invalid decimal","22003");
                BigDecimal number=new BigDecimal(raw);
                if(number.scale()>field.scale() || number.setScale(field.scale()).precision()>field.precision())
                    throw new SQLException("Invalid scale","22003");
                st.setBigDecimal(i,number);
            }else st.setNString(i,raw);
        }else throw new IllegalArgumentException();
    }
}
