package io.github.rivomesh.cdc;

import io.github.rivomesh.Sql;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Objects;

import io.github.rivomesh.cdc.TableRouting.Destination;
import io.github.rivomesh.cdc.TableRouting.HashShards;

/** PostgreSQL routes inserts and moves updates as part of the destination receipt transaction. */
final class PostgresHashShards {
    record Layout(String hash, List<String> relationIds) {}

    private final JdbcSink.Settings settings;
    private final String receipts;

    PostgresHashShards(JdbcSink.Settings settings){
        this.settings=settings;
        receipts=Sql.pg(settings.metadataSchema)+"."+Sql.pg(JdbcSink.metadataName(settings,"shard_layout"));
    }

    static String qualified(Destination table){
        return Sql.pg(table.namespace())+"."+Sql.pg(table.table());
    }

    static boolean exists(Connection connection,Destination table)throws SQLException{
        try(var query=connection.prepareStatement("SELECT to_regclass(?) IS NOT NULL")){
            query.setString(1,qualified(table));
            try(var rows=query.executeQuery()){rows.next();return rows.getBoolean(1);}
        }
    }

    static void requireVersion(Connection connection)throws SQLException{
        if(connection.getMetaData().getDatabaseMajorVersion()<17)
            throw new IllegalStateException("HASH_SHARD_POSTGRES_VERSION_REQUIRED");
    }

    void create(Connection connection,Destination parent,HashShards shards,String definition)throws SQLException{
        requireVersion(connection);
        for(Destination leaf:shards.partitions()){
            if(exists(connection,leaf))throw new IllegalStateException("HASH_SHARD_TARGET_ALREADY_EXISTS");
        }
        try(var sql=connection.createStatement()){
            sql.execute("CREATE TABLE "+qualified(parent)+" ("+definition+") PARTITION BY HASH ("+Sql.pg(shards.key())+")");
            createLeaves(sql,parent,shards);
            sql.execute("CREATE TABLE IF NOT EXISTS "+receipts+" (pipeline_id VARCHAR(128) NOT NULL, "
                    +"subscription_id VARCHAR(128) NOT NULL, table_id VARCHAR(64) NOT NULL, layout_hash VARCHAR(64) NOT NULL, "
                    +"PRIMARY KEY(pipeline_id,subscription_id,table_id))");
        }
    }

    static void createLeaves(java.sql.Statement sql,Destination parent,HashShards shards)throws SQLException{
        for(int i=0;i<shards.partitions().size();i++)
            sql.execute("CREATE TABLE "+qualified(shards.partitions().get(i))+" PARTITION OF "+qualified(parent)
                    +" FOR VALUES WITH (MODULUS "+shards.partitions().size()+", REMAINDER "+i+")");
    }

    /** Hold topology locks while validating catalog identity and writing data or checkpoint receipts. */
    Layout observe(Connection connection,Destination parent,HashShards shards)throws SQLException{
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
            query.setString(2,root);
            try(var rs=query.executeQuery()){
                if(!rs.next()||!rs.getBoolean(2))throw layoutChanged();
                identities[0]=rs.getString(1);
                ids.add(identities[0]);
            }
        }
        var pending=new HashMap<Destination,Integer>();
        for(int i=0;i<shards.partitions().size();i++)
            pending.put(shards.partitions().get(i),i);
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
            query.setString(1,root);
            try(var rs=query.executeQuery()){
                while(rs.next()){
                    Integer remainder=pending.remove(new Destination(rs.getString(1),rs.getString(2)));
                    if(remainder==null||!rs.getBoolean(5)||!bound(shards,remainder).equals(rs.getString(4)))throw layoutChanged();
                    identities[remainder+1]=rs.getString(3);
                    ids.add(identities[remainder+1]);
                }
            }
        }
        if(!pending.isEmpty())throw layoutChanged();
        // Preserve the existing receipt's catalogue ordering. Compare migration identities by hash remainder.
        return new Layout(Codec.sha256(Codec.encode(ids)),List.copyOf(Arrays.asList(identities)));
    }

    private static String bound(HashShards shards,int remainder){
        return "FOR VALUES WITH (modulus "+shards.partitions().size()+", remainder "+remainder+")";
    }

    private static IllegalStateException layoutChanged(){return new IllegalStateException("HASH_SHARD_LAYOUT_CHANGED");}

    void register(Connection connection,String tableId,Destination parent,HashShards shards)throws SQLException{
        String hash=observe(connection,parent,shards).hash();
        try(var stmt=connection.prepareStatement("INSERT INTO "+receipts
                +" (pipeline_id,subscription_id,table_id,layout_hash) VALUES (?,?,?,?)")){
            bind(stmt,tableId);
            stmt.setString(4,hash);
            if(stmt.executeUpdate()!=1)throw layoutChanged();
        }
    }

    void verify(Connection connection,String tableId,Destination parent,HashShards shards)throws SQLException{
        verifiedLayout(connection,tableId,parent,shards);
    }

    Layout verifiedLayout(Connection connection,String tableId,Destination parent,HashShards shards)throws SQLException{
        var layout=observe(connection,parent,shards);
        try(var stmt=connection.prepareStatement("SELECT layout_hash FROM "+receipts+" WHERE pipeline_id=? AND subscription_id=? AND table_id=?")){
            bind(stmt,tableId);
            try(var rs=stmt.executeQuery()){
                if(!rs.next()||!Objects.equals(layout.hash(),rs.getString(1)))throw layoutChanged();
            }
        }
        return layout;
    }

    void relocateReceipt(Connection connection,String tableId,Destination parent,HashShards shards,Layout before)throws SQLException{
        var after=observe(connection,parent,shards);
        if(!before.relationIds().equals(after.relationIds()))throw new IllegalStateException("ROUTE_CUTOVER_RELATION_CHANGED");
        updateLayoutReceipt(connection,tableId,before,after);
    }

    void updateLayoutReceipt(Connection connection,String tableId,Layout before,Layout after)throws SQLException{
        try(var stmt=connection.prepareStatement("UPDATE "+receipts+" SET layout_hash=?"
                +" WHERE pipeline_id=? AND subscription_id=? AND table_id=? AND layout_hash=?")){
            stmt.setString(1,after.hash());
            stmt.setString(2,settings.pipelineId);
            stmt.setString(3,settings.id);
            stmt.setString(4,tableId);
            stmt.setString(5,before.hash());
            if(stmt.executeUpdate()!=1)throw layoutChanged();
        }
    }

    private void bind(java.sql.PreparedStatement statement,String tableId)throws SQLException{
        statement.setString(1,settings.pipelineId);
        statement.setString(2,settings.id);
        statement.setString(3,tableId);
    }
}
