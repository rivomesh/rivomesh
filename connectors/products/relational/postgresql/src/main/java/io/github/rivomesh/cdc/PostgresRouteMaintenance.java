package io.github.rivomesh.cdc;

import io.github.rivomesh.PostgresqlTargetProtocol;
import io.github.rivomesh.api.JdbcHashPartitions.ReceiptScope;
import io.github.rivomesh.api.JdbcRouteMaintenance;
import io.github.rivomesh.api.JdbcTargetMaintenance.Relation;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

import static io.github.rivomesh.cdc.PostgresHashPartitionStore.qualified;

final class PostgresRouteMaintenance implements JdbcRouteMaintenance {
    static final PostgresRouteMaintenance INSTANCE = new PostgresRouteMaintenance();

    private PostgresRouteMaintenance() {}

    @Override public void lock(Connection connection, Relation relation, boolean nowait)throws SQLException{
        try(var sql=connection.createStatement()){
            sql.execute("LOCK TABLE ONLY "+qualified(relation)+" IN ACCESS EXCLUSIVE MODE"+(nowait?" NOWAIT":""));
        }catch(SQLException failure){
            if(nowait&&"55P03".equals(failure.getSQLState()))
                throw new IllegalStateException("ROUTE_CUTOVER_RESHAPE_RELATION_BUSY");
            throw failure;
        }
    }

    @Override public void ensureNamespace(Connection connection, String schema) throws SQLException {
        try (var sql=connection.createStatement()) {
            sql.execute("CREATE SCHEMA IF NOT EXISTS "+PostgresqlTargetProtocol.quote(schema));
        }
    }

    @Override public boolean exists(Connection connection, Relation relation) throws SQLException {
        return PostgresHashPartitionStore.INSTANCE.exists(connection, relation);
    }

    @Override public String relationName(Relation relation) {
        return qualified(relation);
    }

    @Override public void move(Connection connection, Relation before, Relation after)throws SQLException{
        // Rename first so PostgreSQL can move across schemas containing another table with the old name.
        try(var sql=connection.createStatement()){
            String name=before.name();
            if(!name.equals(after.name())){
                sql.execute("ALTER TABLE "+qualified(before)+" RENAME TO "+PostgresqlTargetProtocol.quote(after.name()));
                name=after.name();
            }
            if(!before.schema().equals(after.schema()))
                sql.execute("ALTER TABLE "+PostgresqlTargetProtocol.quote(before.schema())+"."+PostgresqlTargetProtocol.quote(name)
                        +" SET SCHEMA "+PostgresqlTargetProtocol.quote(after.schema()));
        }
    }

    @Override public String objectFingerprint(Connection connection,List<String> ids)throws SQLException{
        var objects=new ArrayList<String>();
        int validPrimaryIndexes=0;
        try(var query=connection.prepareStatement("""
                WITH monitored AS (SELECT pg_catalog.unnest(CAST(? AS pg_catalog.oid[])) AS id)
                SELECT pg_catalog.jsonb_build_array('index',pg_catalog.to_jsonb(i),c.relname,c.relnamespace,c.relam,c.relkind,c.reloptions,
                    (SELECT pg_catalog.array_agg(a.inhparent ORDER BY a.inhparent) FROM pg_catalog.pg_inherits a WHERE a.inhrelid=i.indexrelid))::text AS evidence,
                    i.indisprimary AND i.indisvalid AND i.indisready AND i.indislive AS valid_primary
                FROM pg_catalog.pg_index i JOIN monitored t ON t.id=i.indrelid
                    JOIN pg_catalog.pg_class c ON c.oid=i.indexrelid
                UNION ALL
                SELECT pg_catalog.jsonb_build_array('constraint',pg_catalog.to_jsonb(k))::text,false
                FROM pg_catalog.pg_constraint k JOIN monitored t ON t.id=k.conrelid
                UNION ALL
                SELECT DISTINCT pg_catalog.jsonb_build_array('view',v.oid,v.relname,v.relnamespace,r.oid,r.ev_enabled)::text,false
                FROM monitored t JOIN pg_catalog.pg_depend d ON d.refobjid=t.id
                    JOIN pg_catalog.pg_rewrite r ON r.oid=d.objid JOIN pg_catalog.pg_class v ON v.oid=r.ev_class
                WHERE d.refclassid='pg_catalog.pg_class'::regclass AND d.classid='pg_catalog.pg_rewrite'::regclass
                    AND v.relkind IN ('v','m')
                ORDER BY evidence
                """)){
            query.setString(1,"{"+String.join(",",ids)+"}");
            try(var rows=query.executeQuery()){
                while(rows.next()){
                    objects.add(rows.getString(1));
                    if(rows.getBoolean(2))validPrimaryIndexes++;
                }
            }
        }
        if(validPrimaryIndexes!=ids.size())throw new IllegalStateException("ROUTE_CUTOVER_RELATION_CHANGED");
        return Codec.sha256(Codec.encode(objects));
    }

    @Override public void saveRenameReceipt(Connection connection,ReceiptScope scope,String table,String proof)throws SQLException{
        String receipts=qualified(scope.table());
        try(var sql=connection.createStatement()){
            sql.execute("ALTER TABLE "+receipts+" ADD COLUMN IF NOT EXISTS route_rename_proof VARCHAR(64)");
        }
        try (var update=connection.prepareStatement("UPDATE "+receipts
                +" SET route_rename_proof=? WHERE pipeline_id=? AND subscription_id=? AND table_id=?")) {
            update.setString(1,proof);
            update.setString(2,scope.pipeline());
            update.setString(3,scope.subscription());
            update.setString(4,table);
            if(update.executeUpdate()!=1)throw new IllegalStateException("ROUTE_CUTOVER_RECEIPT_CHANGED");
        }
    }

    @Override public void requireRenameReceipt(Connection connection,ReceiptScope scope,String table,String proof)throws SQLException{
        try(var query=connection.prepareStatement("SELECT pg_catalog.to_jsonb(r)->>'route_rename_proof' FROM "+qualified(scope.table())
                +" r WHERE pipeline_id=? AND subscription_id=? AND table_id=? FOR UPDATE")){
            query.setString(1,scope.pipeline());
            query.setString(2,scope.subscription());
            query.setString(3,table);
            try(var rows=query.executeQuery()){
                if(!rows.next()||!proof.equals(rows.getString(1)))throw new IllegalStateException("ROUTE_CUTOVER_RELATION_CHANGED");
            }
        }
    }

}
