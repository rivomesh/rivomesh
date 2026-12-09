package io.github.rivomesh.cdc;

import io.github.rivomesh.PostgresqlTargetProtocol;
import io.github.rivomesh.api.JdbcHashPartitions;
import io.github.rivomesh.api.JdbcHashRekey;
import io.github.rivomesh.api.JdbcHashReshape;
import io.github.rivomesh.api.JdbcTargetMaintenance.Relation;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Objects;

/** PostgreSQL routes inserts and moves updates as part of the destination receipt transaction. */
final class PostgresHashPartitionStore implements JdbcHashPartitions {
    static final PostgresHashPartitionStore INSTANCE = new PostgresHashPartitionStore();

    private PostgresHashPartitionStore() {}

    @Override public JdbcHashRekey rekey() { return PostgresHashRekey.INSTANCE; }

    @Override public JdbcHashReshape reshape() { return PostgresHashReshape.INSTANCE; }

    static String qualified(Relation table){
        return PostgresqlTargetProtocol.quote(table.schema())+"."+PostgresqlTargetProtocol.quote(table.name());
    }

    @Override public boolean exists(Connection connection, Relation table) throws SQLException {
        try(var query=connection.prepareStatement("SELECT to_regclass(?) IS NOT NULL")){
            query.setString(1,qualified(table));
            try(var rows=query.executeQuery()){rows.next();return rows.getBoolean(1);}
        }
    }

    @Override public void requireVersion(Connection connection) throws SQLException {
        if(connection.getMetaData().getDatabaseMajorVersion()<17)
            throw new IllegalStateException("HASH_SHARD_POSTGRES_VERSION_REQUIRED");
    }

    @Override public void create(Connection connection, ReceiptScope scope, Relation parent, Shards shards, String definition) throws SQLException {
        requireVersion(connection);
        for(Relation leaf:shards.partitions()){
            if(exists(connection, leaf))throw new IllegalStateException("HASH_SHARD_TARGET_ALREADY_EXISTS");
        }
        try(var sql=connection.createStatement()){
            sql.execute("CREATE TABLE "+qualified(parent)+" ("+definition+") PARTITION BY HASH ("+PostgresqlTargetProtocol.quote(shards.key())+")");
            createLeaves(sql, parent, shards);
            sql.execute("CREATE TABLE IF NOT EXISTS "+qualified(scope.table())+" (pipeline_id VARCHAR(128) NOT NULL, "
                    +"subscription_id VARCHAR(128) NOT NULL, table_id VARCHAR(64) NOT NULL, layout_hash VARCHAR(64) NOT NULL, "
                    +"PRIMARY KEY(pipeline_id,subscription_id,table_id))");
        }
    }

    @Override public void createLeaves(Statement sql, Relation parent, Shards shards) throws SQLException {
        for(int i=0;i<shards.partitions().size();i++)
            sql.execute("CREATE TABLE "+qualified(shards.partitions().get(i))+" PARTITION OF "+qualified(parent)
                    +" FOR VALUES WITH (MODULUS "+shards.partitions().size()+", REMAINDER "+i+")");
    }

    /** Hold topology locks while validating catalog identity and writing data or checkpoint receipts. */
    @Override public Layout observe(Connection connection, Relation parent, Shards shards) throws SQLException {
        String root=qualified(parent);
        try(var sql=connection.createStatement()){
            sql.execute("LOCK TABLE ONLY "+root+" IN SHARE UPDATE EXCLUSIVE MODE");
            for(var leaf:shards.partitions())
                sql.execute("LOCK TABLE ONLY "+qualified(leaf)+" IN SHARE UPDATE EXCLUSIVE MODE");
        }
        List<String> ids=new ArrayList<>();
        String[] identities=new String[shards.partitions().size()+1];
        try(var query=connection.prepareStatement("""
                SELECT root.oid::text, part.partstrat='h' AND part.partnatts=1
                    AND col.attname=? AND col.atttypid='pg_catalog.int8'::regtype
                    AND opc.opcdefault AND opc.opcintype=col.atttypid
                    AND root.relpersistence='p' AND NOT root.relispartition
                    AND NOT root.relrowsecurity
                    AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_rewrite r WHERE r.ev_class=root.oid)
                    AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_trigger t WHERE t.tgrelid=root.oid)
                    AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_constraint k WHERE k.conrelid=root.oid AND k.contype='f')
                FROM pg_catalog.pg_partitioned_table part
                JOIN pg_catalog.pg_class root ON root.oid=part.partrelid
                JOIN pg_catalog.pg_attribute col ON col.attrelid=root.oid AND col.attnum=part.partattrs[0]
                JOIN pg_catalog.pg_opclass opc ON opc.oid=part.partclass[0]
                WHERE root.oid=pg_catalog.to_regclass(?)
                """)){
            query.setString(1,shards.key());
            query.setString(2, root);
            try(var rs=query.executeQuery()){
                if(!rs.next()||!rs.getBoolean(2))throw layoutChanged();
                identities[0]=rs.getString(1);
                ids.add(identities[0]);
            }
        }
        var pending=new HashMap<Relation,Integer>();
        for(int i=0;i<shards.partitions().size();i++)
            pending.put(shards.partitions().get(i), i);
        try(var query=connection.prepareStatement("""
                SELECT ns.nspname, leaf.relname, leaf.oid::text, pg_catalog.pg_get_expr(leaf.relpartbound,leaf.oid),
                       leaf.relkind='r' AND leaf.relpersistence='p' AND leaf.relispartition
                       AND NOT leaf.relrowsecurity
                       AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_rewrite r WHERE r.ev_class=leaf.oid)
                       AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_trigger t WHERE t.tgrelid=leaf.oid)
                       AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_constraint k WHERE k.conrelid=leaf.oid AND k.contype='f')
                       AND NOT i.inhdetachpending
                FROM pg_catalog.pg_inherits i
                JOIN pg_catalog.pg_class leaf ON leaf.oid=i.inhrelid
                JOIN pg_catalog.pg_namespace ns ON ns.oid=leaf.relnamespace
                WHERE i.inhparent=pg_catalog.to_regclass(?) ORDER BY ns.nspname,leaf.relname
                """)){
            query.setString(1, root);
            try(var rs=query.executeQuery()){
                while(rs.next()){
                    Integer remainder=pending.remove(new Relation(rs.getString(1),rs.getString(2)));
                    if(remainder==null||!rs.getBoolean(5)||!bound(shards, remainder).equals(rs.getString(4)))throw layoutChanged();
                    identities[remainder+1]=rs.getString(3);
                    ids.add(identities[remainder+1]);
                }
            }
        }
        if(!pending.isEmpty())throw layoutChanged();
        // Preserve the existing receipt's catalogue ordering. Compare migration identities by hash remainder.
        return new Layout(Codec.sha256(Codec.encode(ids)),List.copyOf(Arrays.asList(identities)));
    }

    private static String bound(Shards shards, int remainder){
        return "FOR VALUES WITH (modulus "+shards.partitions().size()+", remainder "+remainder+")";
    }

    private static IllegalStateException layoutChanged(){return new IllegalStateException("HASH_SHARD_LAYOUT_CHANGED");}

    @Override public void register(Connection connection, ReceiptScope scope, String tableId, Relation parent, Shards shards) throws SQLException {
        String hash=observe(connection, parent, shards).hash();
        try(var stmt=connection.prepareStatement("INSERT INTO "+qualified(scope.table())
                +" (pipeline_id,subscription_id,table_id,layout_hash) VALUES (?,?,?,?)")){
            bind(stmt, scope, tableId);
            stmt.setString(4, hash);
            if(stmt.executeUpdate()!=1)throw layoutChanged();
        }
    }

    @Override public Layout verifiedLayout(Connection connection, ReceiptScope scope, String tableId, Relation parent, Shards shards) throws SQLException {
        var layout=observe(connection, parent, shards);
        try(var stmt=connection.prepareStatement("SELECT layout_hash FROM "+qualified(scope.table())+" WHERE pipeline_id=? AND subscription_id=? AND table_id=?")){
            bind(stmt, scope, tableId);
            try(var rs=stmt.executeQuery()){
                if(!rs.next()||!Objects.equals(layout.hash(),rs.getString(1)))throw layoutChanged();
            }
        }
        return layout;
    }

    @Override public void relocateReceipt(Connection connection, ReceiptScope scope, String tableId, Relation parent, Shards shards, Layout before) throws SQLException {
        var after=observe(connection, parent, shards);
        if(!before.relationIds().equals(after.relationIds()))throw new IllegalStateException("ROUTE_CUTOVER_RELATION_CHANGED");
        updateLayoutReceipt(connection, scope, tableId, before, after);
    }

    @Override public void updateLayoutReceipt(Connection connection, ReceiptScope scope, String tableId, Layout before, Layout after) throws SQLException {
        try(var stmt=connection.prepareStatement("UPDATE "+qualified(scope.table())+" SET layout_hash=?"
                +" WHERE pipeline_id=? AND subscription_id=? AND table_id=? AND layout_hash=?")){
            stmt.setString(1,after.hash());
            stmt.setString(2,scope.pipeline());
            stmt.setString(3,scope.subscription());
            stmt.setString(4, tableId);
            stmt.setString(5,before.hash());
            if(stmt.executeUpdate()!=1)throw layoutChanged();
        }
    }

    private static void bind(PreparedStatement statement, ReceiptScope scope, String tableId) throws SQLException {
        statement.setString(1,scope.pipeline());
        statement.setString(2,scope.subscription());
        statement.setString(3, tableId);
    }
}
