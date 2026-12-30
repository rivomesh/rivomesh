package io.github.rivomesh;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.rivomesh.api.JdbcWorkspaceWriteProvider;
import io.github.rivomesh.api.RestrictedJdbcQueryProvider.Endpoint;
import io.github.rivomesh.api.RestrictedJdbcQueryProvider.Transport;
import io.github.rivomesh.api.WorkspaceExtension.Action;
import java.sql.*;
import java.util.*;

/** Result edits only. Legacy credentials and unstructured SQL are not supported. */
public class MysqlGridWriter implements JdbcWorkspaceWriteProvider {
    @Override public String product(){return "MYSQL";}
    @Override public boolean supportsDelete(){return true;}
    @Override public boolean supportsDdl(){return false;}
    @Override public boolean gridOnly(){return true;}
    @Override public Identity inspect(Endpoint e,Table t,boolean ddl){throw new Rejection("WORKSPACE_WRITE_PRODUCT_UNAVAILABLE");}
    @Override public Outcome execute(Endpoint e,Table t,Identity i,Column col,Change c,BeforeCommit guard){
        throw new Rejection("WORKSPACE_WRITE_PRODUCT_UNAVAILABLE");
    }

    MysqlGrid grid() { return new MysqlGrid(); }
    MysqlRestrictedQuery connector() { return new MysqlRestrictedQuery(); }

    void prepareTransaction(Statement statement) throws SQLException {
        statement.execute("SET SESSION innodb_lock_wait_timeout=2, lock_wait_timeout=2");
    }

    private MysqlGrid.Source verify(Connection db,Table table,Identity expected) throws SQLException {
        var source=grid().describe(db,table.schema(),table.name());
        var fields=new HashMap<>(table.fields());
        fields.put(table.key(),table.keyType());
        if(source==null || source.identity()==null || !source.identity().equals(expected) || !source.key().equals(table.key())
                || !source.columns().keySet().equals(fields.keySet()) || source.columns().entrySet().stream()
                .anyMatch(e->io.github.rivomesh.api.WorkspaceExtension.Column.bindingType(e.getValue())!=fields.get(e.getKey())))
            throw new Rejection("WORKSPACE_WRITE_DESTINATION_CHANGED");
        return source;
    }

    @Override public Outcome executeGrid(Endpoint endpoint,Table table,Identity identity,List<Change> changes,BeforeCommit guard,boolean allowPublicKeyRetrieval){
        if(!table.schema().equals(endpoint.database()) || changes.isEmpty() || changes.size()>16 ||
                endpoint.rootCertificatePath()!=null) throw new Rejection("WORKSPACE_WRITE_PRODUCT_UNAVAILABLE");
        var evidence=new ArrayList<StatementEvidence>();
        Connection db=null;
        boolean committing=false;
        try {
            var transport=new Transport(null,null,false,(driver,url,user,password,options)->{
                var props=new Properties();
                props.putAll(options);
                // Expect one matched row even when a submitted value is unchanged.
                props.setProperty("useAffectedRows","false");
                props.setProperty("user",user);
                props.setProperty("password",password);
                return new com.mysql.cj.jdbc.Driver().connect(url,props);
            },allowPublicKeyRetrieval);
            db=connector().open(endpoint,transport);
            db.setAutoCommit(false);
            try(var lock=db.createStatement()){
                prepareTransaction(lock);
                lock.executeQuery("SELECT * FROM "+MysqlGrid.quote(table.schema())+"."+MysqlGrid.quote(table.name())+" LIMIT 0").close();
            }
            var source=verify(db,table,identity);
            for(var change:changes)apply(db,table,source,change,evidence);
            verify(db,table,identity);
            guard.verify();
            committing=true;
            db.commit();
            return new Outcome(State.COMMITTED,"WORKSPACE_WRITE_COMMITTED",null,evidence);
        } catch(Exception failure) {
            if(committing)return new Outcome(State.OUTCOME_UNKNOWN,"WORKSPACE_WRITE_OUTCOME_UNKNOWN",null,evidence);
            String code=failure instanceof SQLException?"WORKSPACE_WRITE_DATABASE_ERROR":"WORKSPACE_WRITE_REAUTHORIZATION_FAILED";
            if(failure instanceof Rejection && Set.of("WORKSPACE_WRITE_DESTINATION_CHANGED","WORKSPACE_WRITE_ROW_CHANGED")
                    .contains(failure.getMessage()))code=failure.getMessage();
            return new Outcome(State.ROLLED_BACK,code,null,evidence);
        } finally {
            if(db!=null){
                if(!committing)try{db.rollback();}catch(SQLException ignored){}
                try{db.close();}catch(SQLException ignored){}
            }
        }
    }

    boolean rejectsWarning(SQLWarning warning) { return warning!=null; }

    private void apply(Connection db,Table table,MysqlGrid.Source source,Change change,List<StatementEvidence> evidence) throws SQLException {
        var before=new HashMap<>(change.expected());
        var after=new HashMap<>(change.values());
        var action=Action.valueOf(change.operation().name());
        if(action!=Action.INSERT && !before.keySet().equals(table.fields().keySet())
                || !table.fields().keySet().containsAll(after.keySet()) || action==Action.DELETE && !table.allowDelete())
            throw new IllegalArgumentException("INVALID_CHANGE");
        (action==Action.INSERT?after:before).put(table.key(),change.key());
        var mutation=MysqlGridPlan.build(table.schema(),table.name(),table.key(),action,before.keySet(),after.keySet(),
                table.fields().keySet().stream().filter(name->table.fields().get(name)==Type.TEXT)
                        .collect(java.util.stream.Collectors.toSet()));
        try(var command=db.prepareStatement(mutation.sql())){
            command.setQueryTimeout(3);
            var parameters=new ArrayList<Parameter>();
            int n=0;
            for(var name:mutation.columns()){
                JsonNode value=(n<after.size()?after:before).get(name);
                Type type=name.equals(table.key())?table.keyType():table.fields().get(name);
                parameters.add(new Parameter(type,value.isNull()?null:value.asText()));
                if(value.isNull())command.setNull(++n,type==Type.TEXT?Types.VARCHAR:type==Type.INTEGER?Types.INTEGER:Types.BIGINT);
                else if(type==Type.TEXT && value.isTextual())command.setString(++n,value.textValue());
                else if(value.isIntegralNumber() && value.canConvertToLong())command.setLong(++n,value.longValue());
                else throw new IllegalArgumentException("INVALID_CHANGE");
            }
            try {
                int count=command.executeUpdate();
                evidence.add(new StatementEvidence(mutation.sql(),parameters,count,null));
                if(count!=1 || rejectsWarning(command.getWarnings()))throw new Rejection("WORKSPACE_WRITE_ROW_CHANGED");
            } catch(SQLException failure){
                evidence.add(new StatementEvidence(mutation.sql(),parameters,null,failure.getSQLState()));
                throw failure;
            }
        }
        var expected=new HashMap<>(before);
        expected.putAll(after);
        verifyRow(db,table,source,change.key(),action,expected);
    }

    // A matched row alone does not prove that the server stored the submitted values.
    private static void verifyRow(Connection db, Table table, MysqlGrid.Source source, JsonNode key, Action action,
                                  Map<String,JsonNode> expected) throws SQLException {
        var documents=table.fields().keySet().stream().filter(n->source.columns().get(n)==Types.LONGVARCHAR).toList();
        String sql="SELECT *"+", JSON_EXTRACT(?, '$')".repeat(documents.size())+" FROM "+MysqlGrid.quote(table.schema())+"."+MysqlGrid.quote(table.name())
                +" WHERE "+MysqlGrid.quote(table.key())+"=? FOR UPDATE";
        try(var read=db.prepareStatement(sql)){
            read.setQueryTimeout(3);
            int index=1;
            for(String name:documents) {
                var value=expected.get(name);
                read.setString(index++,value==null || value.isNull()?null:value.asText());
            }
            read.setLong(index,key.longValue());
            try(var rows=read.executeQuery()){
                if(action==Action.DELETE){
                    if(rows.next())throw new Rejection("WORKSPACE_WRITE_ROW_CHANGED");
                    return;
                }
                if(!rows.next())throw new Rejection("WORKSPACE_WRITE_ROW_CHANGED");
                for(var name:table.fields().keySet()){
                    var value=expected.get(name);
                    String text=value==null || value.isNull()?null:value.asText();
                    int doc=documents.indexOf(name);
                    if(doc>=0)text=rows.getString(source.columns().size()+doc+1);
                    if(!GridScalar.same(source.columns().get(name),text,rows.getString(name)))throw new Rejection("WORKSPACE_WRITE_ROW_CHANGED");
                }
                if(rows.next())throw new Rejection("WORKSPACE_WRITE_ROW_CHANGED");
            }
        }
    }
}
