package io.github.rivomesh.h2;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.JdbcGridWriter;
import io.github.rivomesh.JdbcGridPlan;
import io.github.rivomesh.api.RestrictedJdbcQueryProvider.Endpoint;
import io.github.rivomesh.api.RestrictedJdbcQueryProvider.Transport;
import java.sql.*;
import java.util.*;

public final class H2GridWriter extends JdbcGridWriter<H2Grid.Source> {
    @Override public String product(){return H2Connection.PRODUCT;}
    @Override public String gridCatalog(String database){return database.toUpperCase(Locale.ROOT);}
    @Override protected JdbcGridPlan planner(){return new H2Grid.Plan();}
    @Override protected Connection open(Endpoint endpoint,Transport transport)throws SQLException{
        if(!"disable".equals(endpoint.sslMode()) || transport.trustStorePath()!=null)
            throw new Rejection("WORKSPACE_WRITE_PRODUCT_UNAVAILABLE");
        return new H2RestrictedQuery().open(endpoint);
    }
    @Override protected void begin(Connection db,Endpoint endpoint,Table table,Identity identity)throws SQLException{
        db.setTransactionIsolation(Connection.TRANSACTION_SERIALIZABLE);
        db.setAutoCommit(false);
    }
    @Override protected H2Grid.Source verify(Connection db,Table table,Identity identity)throws SQLException{
        var source=H2Grid.describe(db,table.schema().toUpperCase(Locale.ROOT),table.name().toUpperCase(Locale.ROOT));
        var names=new HashSet<String>();
        table.fields().keySet().forEach(n->names.add(n.toUpperCase(Locale.ROOT)));
        names.add(table.key().toUpperCase(Locale.ROOT));
        if(identity==null || source==null || !identity.equals(source.identity()) || !table.key().equalsIgnoreCase(source.key())
                || !source.fields().keySet().equals(names))throw new Rejection("WORKSPACE_WRITE_DESTINATION_CHANGED");
        return source;
    }
    @Override protected void bind(PreparedStatement st,H2Grid.Source source,JdbcGridPlan.Parameter p,
                                  JsonNode value,List<Parameter> params)throws SQLException{
        int type=source.fields().get(p.name().toUpperCase(Locale.ROOT));
        params.add(new Parameter(type==Types.BIGINT?Type.BIGINT:Type.TEXT,value.isNull()?null:value.asText()));
        int i=params.size();
        if(value.isNull())st.setNull(i,type);
        else if(type==Types.BIGINT && value.isIntegralNumber() && value.canConvertToLong())st.setLong(i,value.longValue());
        else if(type==Types.VARCHAR && value.isTextual())st.setString(i,value.textValue());
        else throw new IllegalArgumentException();
    }
}
