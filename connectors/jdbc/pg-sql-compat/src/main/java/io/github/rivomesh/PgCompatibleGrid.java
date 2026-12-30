package io.github.rivomesh;

import io.github.rivomesh.api.JdbcWorkspaceWriteProvider;
import io.github.rivomesh.api.RestrictedJdbcQueryProvider.Endpoint;
import io.github.rivomesh.api.RestrictedJdbcQueryProvider.Transport;
import java.sql.*;
import java.util.*;

/** Adapter for vendor-loaded drivers with PostgreSQL base-column metadata. */
abstract class PgCompatibleGrid extends PgGridOrigin {
    abstract PgCompatibleRestrictedQuery provider();

    @Override public Descriptor descriptor() {
        return new Descriptor(provider().product(),"result.origin",1,View.TABLE,Set.of(Action.QUERY),500);
    }
    @Override String indexWidth() { return "indnatts"; }

    @Override Base base(ResultSetMetaData metadata,int index) throws SQLException {
        try {
            var type=metadata.getClass();
            return new Base((String)type.getMethod("getBaseSchemaName",int.class).invoke(metadata,index),
                    (String)type.getMethod("getBaseTableName",int.class).invoke(metadata,index),
                    (String)type.getMethod("getBaseColumnName",int.class).invoke(metadata,index));
        } catch (ReflectiveOperationException failure) {
            throw new SQLException("UNVERIFIED_RESULT",failure);
        }
    }

    @Override JdbcWorkspaceWriteProvider.Identity verify(Connection db, JdbcWorkspaceWriteProvider.Table table,
                                                        Set<String> insertOnly) throws SQLException {
        return identify(db,table,provider(),null);
    }

    private static JdbcWorkspaceWriteProvider.Identity identify(Connection db,JdbcWorkspaceWriteProvider.Table table,
                                                                PgCompatibleRestrictedQuery provider,Map<String,String> casts) throws SQLException {
        String sql="SELECT d.oid,c.oid,c.relfilenode,a.attname,a.atttypid,a.attnotnull,a.attnum=k.indkey[0],a.atttypmod "
                +provider.relations("""
                    JOIN pg_catalog.pg_database d ON d.datname=current_database()
                    JOIN pg_catalog.pg_attribute a ON a.attrelid=c.oid
                    JOIN pg_catalog.pg_index k ON k.indrelid=c.oid
                    """)+"""
                    AND n.nspname=? AND c.relname=? AND c.relpersistence='p'
                    AND a.attnum>0 AND NOT a.attisdropped
                    AND k.indisprimary AND k.indisvalid AND k.indimmediate AND k.indnatts=1
                    AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_index i WHERE i.indrelid=c.oid AND NOT i.indisprimary)
                    AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_attrdef x WHERE x.adrelid=c.oid)
                    AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_constraint x WHERE x.conrelid=c.oid AND x.contype<>'p')
                    ORDER BY a.attnum LIMIT 65
                    """;
        var expected=new HashMap<>(PgWorkspaceStatements.oids(table));
        var shape=new StringBuilder();
        String database=null,relation=null,storage=null;
        try (var stmt=db.prepareStatement(sql)) {
            stmt.setQueryTimeout(4);
            stmt.setString(1,table.schema());
            stmt.setString(2,table.name());
            try(var rows=stmt.executeQuery()){
                while(rows.next()){
                    database=rows.getString(1);
                    relation=rows.getString(2);
                    storage=rows.getString(3);
                    String name=rows.getString(4);
                    int oid=rows.getInt(5);
                    if(!Objects.equals(expected.remove(name),PgGridType.binding(name,oid,casts))
                            || table.key().equals(name)!=rows.getBoolean(7)) throw PgWorkspaceStatements.rejected();
                    shape.append(name).append(':').append(oid).append(':').append(rows.getBoolean(6))
                            .append(':').append(rows.getInt(8)).append(';');
                }
            }
        }
        if(!expected.isEmpty() || storage==null || storage.equals("0")) throw PgWorkspaceStatements.rejected();
        return new JdbcWorkspaceWriteProvider.Identity(database,relation,storage,
                UUID.nameUUIDFromBytes(shape.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8)).toString());
    }

    abstract static class Planner extends PgGridPlan {
        abstract String product();
        @Override public Descriptor descriptor(){
            return new Descriptor(product(),"change.plan",1,View.TABLE,Set.of(Action.INSERT,Action.UPDATE,Action.DELETE),200);
        }
    }

    abstract static class Writer implements JdbcWorkspaceWriteProvider {
        abstract PgCompatibleRestrictedQuery provider();
        @Override public String product(){return provider().product();}
        @Override public boolean supportsDelete(){return true;}
        @Override public boolean supportsBatch(){return true;}
        @Override public boolean supportsDdl(){return false;}
        @Override public boolean gridOnly(){return true;}
        @Override public Identity inspect(Endpoint e,Table t,boolean ddl){throw PgWorkspaceStatements.rejected();}
        @Override public Outcome execute(Endpoint e,Table t,Identity i,Column col,Change c,BeforeCommit guard){
            throw PgWorkspaceStatements.rejected();
        }

        @Override public Outcome executeGrid(Endpoint endpoint,Table table,Identity identity,List<Change> changes,
                                             BeforeCommit guard,Transport transport){
            if(identity==null || changes.isEmpty() || changes.size()>16)throw PgWorkspaceStatements.rejected();
            var execution=new PgWorkspaceStatements.Execution(true);
            Connection db=null;
            boolean committing=false;
            try {
                var profile=provider();
                db=profile.session(endpoint,transport,false);
                PgWorkspaceStatements.statement(db,"LOCK TABLE ONLY "+PgWorkspaceStatements.qualified(table)
                        +" IN SHARE ROW EXCLUSIVE MODE NOWAIT");
                var casts=new HashMap<String,String>();
                if(!identity.equals(identify(db,table,profile,casts)))throw new Rejection("WORKSPACE_WRITE_DESTINATION_CHANGED");
                for(var change:changes){
                    if(change.operation().ddl() || change.operation()!=Operation.INSERT &&
                            !change.expected().keySet().equals(table.fields().keySet()))throw PgWorkspaceStatements.rejected();
                    execution.applyGrid(db,table,change,casts);
                }
                guard.verify();
                committing=true;
                db.commit();
                return execution.outcome(State.COMMITTED,"WORKSPACE_WRITE_COMMITTED",null);
            }catch(Exception failure){
                if(committing)return execution.outcome(State.OUTCOME_UNKNOWN,"WORKSPACE_WRITE_OUTCOME_UNKNOWN",null);
                String code=failure instanceof Rejection ? failure.getMessage() : failure instanceof SQLException e
                        ? PgWorkspaceStatements.outcomeCode(e) : "WORKSPACE_WRITE_REAUTHORIZATION_FAILED";
                return execution.outcome(State.ROLLED_BACK,code,null);
            }finally{
                if(db!=null){
                    if(!committing)PgWorkspaceStatements.rollback(db);
                    try{db.close();}catch(SQLException ignored){}
                }
            }
        }
    }
}
