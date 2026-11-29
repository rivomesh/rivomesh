package io.github.rivomesh.cdc;

import io.github.rivomesh.PipelineConfig;
import io.github.rivomesh.Sql;
import io.github.rivomesh.TargetOwnership;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

import static io.github.rivomesh.cdc.PostgresHashShards.qualified;

/** Bounded redistribution among two to thirty-two hash leaves under the existing parent. */
final class PostgresHashReshape {
    private static final long MAX_RELATION_BYTES=256L*1024*1024, MAX_ROW_BYTES=256*1024, MAX_DATA_BYTES=128L*1024*1024;
    private static final int MAX_ROWS=100_000, MAX_EVIDENCE_BYTES=2048;

    record Cut(String pipeline,String target,String table,String generation,String snapshot,long sequence,long epoch,
               String oldFingerprint,String newFingerprint) {}
    record Rows(int count,String sha256) {}
    record Evidence(String cut,List<String> beforeOids,List<String> afterOids,String layoutHash,String parentObjects,Rows rows) {}

    private PostgresHashReshape() {}

    static boolean supports(TableRouting.Destination before,TableRouting.Destination after,TableRouting.HashShards from,
                            TableRouting.HashShards to,PipelineConfig.Target original,PipelineConfig.Target candidate,int targets){
        if(targets!=1||!original.explicitTablesOnly||!candidate.explicitTablesOnly||original.tableRoutes.size()!=1
                ||candidate.tableRoutes.size()!=1||!before.equals(after)||from==null||to==null||!from.key().equals(to.key()))return false;
        return supportedCounts(from.partitions().size(),to.partitions().size())
                &&ordinarySchema(before.namespace())&&distinctOrdinaryLeaves(from)&&distinctOrdinaryLeaves(to);
    }

    static Evidence reshape(Connection connection,PostgresHashShards shards,TableRouting.Destination parent,
                            TableRouting.HashShards from,TableRouting.HashShards to,Cut cut,TableSchema table,
                            String metadata,PostgresHashShards.Layout original,String parentObjects)throws Exception{
        configureCopy(connection,table);
        String prior=read(connection,metadata,cut);
        if(prior!=null)validateLayout(decode(prior),original);
        requireProfile(connection,original.relationIds());
        try(var sql=connection.createStatement()){
            sql.execute("SET LOCAL synchronous_commit TO on");
        }
        var before=rows(connection,parent,table);
        var previousSchemas=new HashSet<String>();
        previousSchemas.add(parent.namespace());
        from.partitions().forEach(leaf->previousSchemas.add(leaf.namespace()));
        for(var leaf:unshared(to,from)){
            if(previousSchemas.add(leaf.namespace()))prepareNamespace(connection,leaf);
            if(PostgresHashShards.exists(connection,leaf))throw new IllegalStateException("ROUTE_CUTOVER_DESTINATION_EXISTS");
            TargetOwnership.claim(connection,leaf.namespace(),leaf.table(),cut.pipeline(),cut.target(),cut.generation(),TargetOwnership.CURRENT_TABLE);
        }
        var previous=new ArrayList<String>();
        try(var sql=connection.createStatement()){
            for(var leaf:from.partitions()){
                String name="_rm_reshape_"+UUID.randomUUID().toString().replace("-","");
                sql.execute("ALTER TABLE "+qualified(parent)+" DETACH PARTITION "+qualified(leaf));
                sql.execute("ALTER TABLE "+qualified(leaf)+" RENAME TO "+Sql.pg(name));
                previous.add(Sql.pg(leaf.namespace())+"."+Sql.pg(name));
            }
            PostgresHashShards.createLeaves(sql,parent,to);
            String fields=table.columns.stream().map(column->Sql.pg(column.name)).collect(Collectors.joining(","));
            String select="SELECT "+fields+" FROM ";
            String source=previous.stream().map(relation->select+relation).collect(Collectors.joining(" UNION ALL "));
            if(sql.executeUpdate("INSERT INTO "+qualified(parent)+" ("+fields+") "+source)!=before.count())throw changed();
            if(!before.equals(rows(connection,parent,table)))throw changed();
            sql.execute("DROP TABLE "+String.join(",",previous)+" RESTRICT");
        }
        var replacement=shards.observe(connection,parent,to);
        requireProfile(connection,replacement.relationIds());
        var evidence=new Evidence(fingerprint(cut),original.relationIds(),replacement.relationIds(),replacement.hash(),parentObjects,before);
        validate(cut,evidence,replacement,parentObjects,from.partitions().size());
        for(var leaf:to.partitions())TargetOwnership.lockAndVerify(connection,leaf.namespace(),leaf.table(),cut.pipeline(),cut.target(),
                cut.generation(),TargetOwnership.CURRENT_TABLE);
        for(var leaf:unshared(from,to))release(connection,leaf,cut);
        shards.updateLayoutReceipt(connection,table.id,original,replacement);
        save(connection,metadata,cut,evidence,prior);
        return evidence;
    }

    static Evidence recover(Connection connection,TableRouting.Destination parent,Cut cut,TableSchema table,
                            String metadata,PostgresHashShards.Layout layout,String parentObjects,
                            TableRouting.HashShards from,TableRouting.HashShards to)throws Exception{
        configureCopy(connection,table);
        Evidence evidence=decode(read(connection,metadata,cut));
        validate(cut,evidence,layout,parentObjects,from.partitions().size());
        requireProfile(connection,layout.relationIds());
        for(var leaf:unshared(from,to))requireReleased(connection,leaf,cut);
        if(!evidence.rows().equals(rows(connection,parent,table)))throw changed();
        return evidence;
    }

    static String priorProof(Connection connection,String metadata,Cut cut,PostgresHashShards.Layout layout)throws Exception{
        String previous=read(connection,metadata,cut);
        if(previous!=null)validateLayout(decode(previous),layout);
        return previous;
    }

    static void clearPriorProof(Connection connection,String metadata,Cut cut,String previous)throws SQLException{
        if(previous==null)return;
        try(var statement=connection.prepareStatement("UPDATE "+metadata+" SET route_reshape_evidence=NULL"
                +" WHERE pipeline_id=? AND subscription_id=? AND table_id=? AND route_reshape_evidence=?")){
            bind(statement,cut,1);
            statement.setString(4,previous);
            if(statement.executeUpdate()!=1)throw changed();
        }
    }

    private static String read(Connection connection,String metadata,Cut cut)throws SQLException{
        try(var query=connection.prepareStatement("SELECT pg_catalog.to_jsonb(r)->>'route_reshape_evidence' FROM "+metadata
                +" r WHERE pipeline_id=? AND subscription_id=? AND table_id=? FOR UPDATE")){
            bind(query,cut,1);
            try(var result=query.executeQuery()){
                if(!result.next())throw changed();
                return result.getString(1);
            }
        }
    }

    private static Evidence decode(String encoded){
        if(encoded==null||encoded.length()>MAX_EVIDENCE_BYTES)throw changed();
        Evidence evidence;
        try{evidence=Codec.JSON.readValue(encoded,Evidence.class);}
        catch(IOException malformed){throw changed();}
        if(evidence==null||!encoded.equals(Codec.encode(evidence)))throw changed();
        return evidence;
    }

    static Map<String,Object> report(Evidence evidence){
        int previous=evidence.beforeOids().size()-1,current=evidence.afterOids().size()-1;
        return Map.of("previousLeaves",previous,"currentLeaves",current,"parentOid",evidence.afterOids().getFirst(),
                "previousLeafOids",evidence.beforeOids().subList(1,previous+1),"currentLeafOids",evidence.afterOids().subList(1,current+1),
                "verifiedRows",evidence.rows().count());
    }

    private static void release(Connection connection,TableRouting.Destination leaf,Cut cut)throws SQLException{
        try(var statement=connection.prepareStatement("DELETE FROM "+ownerTable(leaf)
                +" WHERE table_name=? AND pipeline_id=? AND subscription_id=? AND generation=?")){
            statement.setString(1,leaf.table());
            statement.setString(2,cut.pipeline());
            statement.setString(3,cut.target());
            statement.setString(4,cut.generation());
            if(statement.executeUpdate()!=1)throw changed();
        }
    }

    private static void requireReleased(Connection connection,TableRouting.Destination leaf,Cut cut)throws SQLException{
        TargetOwnership.requirePostgresLayout(connection,leaf.namespace());
        if(!PostgresHashShards.exists(connection,new TableRouting.Destination(leaf.namespace(),TargetOwnership.CURRENT_TABLE)))return;
        try(var query=connection.prepareStatement("SELECT 1 FROM "+ownerTable(leaf)
                +" WHERE table_name=? AND pipeline_id=? AND subscription_id=? FOR UPDATE")){
            query.setString(1,leaf.table());
            query.setString(2,cut.pipeline());
            query.setString(3,cut.target());
            try(var rows=query.executeQuery()){
                if(rows.next())throw changed();
            }
        }
    }

    private static String ownerTable(TableRouting.Destination leaf){
        return Sql.pg(leaf.namespace())+"."+Sql.pg(TargetOwnership.CURRENT_TABLE);
    }

    private static boolean ordinarySchema(String namespace){
        String name=namespace.toLowerCase(Locale.ROOT);
        return !name.startsWith("pg_")&&!"information_schema".equals(name);
    }

    private static boolean distinctOrdinaryLeaves(TableRouting.HashShards shards){
        return new HashSet<>(shards.partitions()).size()==shards.partitions().size()
                &&shards.partitions().stream().allMatch(leaf->ordinarySchema(leaf.namespace()));
    }

    private static List<TableRouting.Destination> unshared(TableRouting.HashShards from,TableRouting.HashShards to){
        var retained=new HashSet<>(to.partitions());
        return from.partitions().stream().filter(leaf->!retained.contains(leaf)).toList();
    }

    private static void prepareNamespace(Connection connection,TableRouting.Destination leaf)throws SQLException{
        try(var sql=connection.createStatement()){
            sql.execute("CREATE SCHEMA IF NOT EXISTS "+Sql.pg(leaf.namespace()));
        }
        TargetOwnership.requirePostgresLayout(connection,leaf.namespace());
        try(var query=connection.prepareStatement("""
                SELECT n.nspowner=actor.oid AND pg_catalog.has_schema_privilege(actor.oid,n.oid,'USAGE,CREATE') AND NOT EXISTS (
                    SELECT FROM pg_catalog.pg_class c WHERE c.relnamespace=n.oid AND c.relname=?
                    AND (c.relowner<>actor.oid OR c.relforcerowsecurity OR c.relispartition
                        OR EXISTS (SELECT FROM pg_catalog.pg_rewrite r WHERE r.ev_class=c.oid)
                        OR EXISTS (SELECT FROM pg_catalog.pg_trigger t WHERE t.tgrelid=c.oid)
                        OR EXISTS (SELECT FROM pg_catalog.pg_inherits i WHERE i.inhrelid=c.oid OR i.inhparent=c.oid)
                        OR EXISTS (SELECT FROM pg_catalog.pg_index i WHERE i.indrelid=c.oid AND (i.indexprs IS NOT NULL OR i.indpred IS NOT NULL))
                        OR EXISTS (SELECT FROM pg_catalog.pg_constraint k WHERE (k.conrelid=c.oid AND k.contype<>'p')
                            OR (k.confrelid=c.oid AND k.contype='f'))))
                FROM pg_catalog.pg_namespace n, (SELECT oid FROM pg_catalog.pg_roles WHERE rolname=current_user) actor
                WHERE n.nspname=?
                """)){
            query.setString(1,TargetOwnership.CURRENT_TABLE);
            query.setString(2,leaf.namespace());
            try(var result=query.executeQuery()){
                if(!result.next()||!result.getBoolean(1))throw new IllegalStateException("ROUTE_CUTOVER_RESHAPE_SCHEMA_OWNERSHIP");
            }
        }
        TargetOwnership.initialize(connection,leaf.namespace(),false,TargetOwnership.CURRENT_TABLE);
    }

    private static void requireProfile(Connection connection,List<String> relations)throws SQLException{
        requireProfile(connection,relations,MAX_RELATION_BYTES);
    }

    static void requireProfile(Connection connection,List<String> relations,long maximumRelationBytes)throws SQLException{
        // PostgreSQL maintains pg_attver itself. Only user-set column options can be lost during replacement.
        try(var query=connection.prepareStatement("""
                WITH monitored(id) AS (SELECT pg_catalog.unnest(CAST(? AS pg_catalog.oid[]))),
                     parent(id) AS (SELECT CAST(? AS pg_catalog.oid)),
                     leaves(id) AS (SELECT id FROM monitored WHERE id<>(SELECT id FROM parent)),
                     leaf_objects(id,class) AS (
                         SELECT id,'pg_catalog.pg_class'::regclass FROM leaves
                         UNION ALL SELECT indexrelid,'pg_catalog.pg_class'::regclass FROM pg_catalog.pg_index
                           WHERE indrelid IN (SELECT id FROM leaves)
                         UNION ALL SELECT oid,'pg_catalog.pg_constraint'::regclass FROM pg_catalog.pg_constraint
                           WHERE conrelid IN (SELECT id FROM leaves))
                SELECT pg_catalog.current_setting('server_version_num')::integer BETWEEN 170000 AND 179999
                    AND pg_catalog.current_setting('fsync')='on'
                    AND pg_catalog.current_setting('full_page_writes')='on'
                    AND NOT pg_catalog.pg_is_in_recovery()
                    AND NOT EXISTS (SELECT FROM pg_catalog.pg_publication WHERE puballtables)
                    AND NOT EXISTS (SELECT FROM pg_catalog.pg_publication_rel WHERE prrelid IN (SELECT id FROM monitored))
                    AND NOT EXISTS (SELECT FROM pg_catalog.pg_publication_namespace p JOIN pg_catalog.pg_class c
                                    ON c.relnamespace=p.pnnspid WHERE c.oid IN (SELECT id FROM monitored))
                    AND NOT EXISTS (SELECT FROM pg_catalog.pg_event_trigger WHERE evtenabled<>'D')
                    AND NOT EXISTS (SELECT FROM pg_catalog.pg_class t JOIN leaves l ON t.oid=l.id
                                    JOIN pg_catalog.pg_class p ON p.oid=(SELECT id FROM parent)
                                    WHERE t.relowner<>p.relowner OR t.relacl IS NOT NULL OR t.reloptions IS NOT NULL
                                       OR t.reltablespace<>0 OR t.relreplident<>'d' OR t.relrowsecurity OR t.relforcerowsecurity
                                       OR t.relam<>(SELECT oid FROM pg_catalog.pg_am WHERE amname='heap'))
                    AND NOT EXISTS (SELECT FROM pg_catalog.pg_attribute a JOIN monitored r ON a.attrelid=r.id
                                    WHERE a.attnum>0 AND (a.attisdropped OR a.atthasdef OR a.attgenerated<>''
                                     OR a.attidentity<>'' OR a.atthasmissing OR a.attacl IS NOT NULL OR a.attndims<>0 OR EXISTS
                                        (SELECT FROM pg_catalog.unnest(a.attoptions) option WHERE option !~ '^pg_attver=[0-9]+$')))
                    AND NOT EXISTS (SELECT FROM pg_catalog.pg_attribute a JOIN monitored r ON a.attrelid=r.id
                                    WHERE a.attnum>0 AND NOT (
                                      a.atttypid IN ('pg_catalog.int2'::regtype,'pg_catalog.int4'::regtype,'pg_catalog.int8'::regtype,
                                                    'pg_catalog.bool'::regtype,'pg_catalog.float4'::regtype,'pg_catalog.float8'::regtype,
                                                    'pg_catalog.date'::regtype,'pg_catalog.timestamp'::regtype,
                                                    'pg_catalog.timestamptz'::regtype,'pg_catalog.time'::regtype,'pg_catalog.interval'::regtype)
                                      OR a.atttypid IN ('pg_catalog.varchar'::regtype,'pg_catalog.bpchar'::regtype) AND a.atttypmod BETWEEN 5 AND 1028
                                      OR a.atttypid='pg_catalog.numeric'::regtype AND a.atttypmod>0))
                    AND NOT EXISTS (SELECT FROM pg_catalog.pg_constraint c JOIN monitored r ON c.conrelid=r.id
                                    WHERE c.contype NOT IN ('p','u') OR
                                        (r.id<>(SELECT id FROM parent) AND c.conparentid=0))
                    AND NOT EXISTS (SELECT FROM pg_catalog.pg_constraint c WHERE c.contype='f'
                                    AND c.confrelid IN (SELECT id FROM monitored))
                    AND NOT EXISTS (SELECT FROM pg_catalog.pg_index i JOIN leaves l ON l.id=i.indrelid
                                    JOIN pg_catalog.pg_class c ON c.oid=i.indexrelid
                                    WHERE c.reloptions IS NOT NULL OR c.reltablespace<>0
                                      OR NOT (i.indisvalid AND i.indislive AND i.indisready) OR NOT EXISTS
                                        (SELECT FROM pg_catalog.pg_inherits h JOIN pg_catalog.pg_index inherited
                                         ON inherited.indexrelid=h.inhparent
                                         WHERE h.inhrelid=i.indexrelid AND inherited.indrelid=(SELECT id FROM parent)))
                    AND NOT EXISTS (SELECT FROM pg_catalog.pg_depend d JOIN leaves l ON l.id=d.refobjid
                                    WHERE d.refclassid='pg_catalog.pg_class'::regclass
                                      AND d.classid IN ('pg_catalog.pg_rewrite'::regclass,'pg_catalog.pg_policy'::regclass,
                                                       'pg_catalog.pg_statistic_ext'::regclass))
                    AND NOT EXISTS (SELECT FROM pg_catalog.pg_description d JOIN leaf_objects l
                                    ON l.id=d.objoid AND l.class=d.classoid)
                    AND NOT EXISTS (SELECT FROM pg_catalog.pg_seclabel d JOIN leaf_objects l
                                    ON l.id=d.objoid AND l.class=d.classoid)
                    AND NOT EXISTS (SELECT FROM pg_catalog.pg_seclabel d JOIN monitored r ON r.id=d.objoid
                                    WHERE d.classoid='pg_catalog.pg_class'::regclass),
                    (SELECT sum(pg_catalog.pg_total_relation_size(id)) FROM leaves) <= ?
                """)){
            query.setString(1,"{"+String.join(",",relations)+"}");
            query.setString(2,relations.getFirst());
            query.setLong(3,maximumRelationBytes);
            try(var result=query.executeQuery()){
                if(!result.next()||!result.getBoolean(1))throw new IllegalStateException("ROUTE_CUTOVER_RESHAPE_DEPENDENCY_UNSUPPORTED");
                if(!result.getBoolean(2))throw tooLarge();
            }
        }
    }

    private static Rows rows(Connection connection,TableRouting.Destination parent,TableSchema table)throws Exception{
        if(table.primaryKey.isEmpty())throw changed();
        String keys=table.primaryKey.stream().map(Sql::pg).collect(Collectors.joining(","));
        var digest=MessageDigest.getInstance("SHA-256");
        var length=ByteBuffer.allocate(Integer.BYTES);
        long size=0;
        int count=0;
        try(var sql=connection.createStatement()){
            sql.execute("SET LOCAL TIME ZONE 'UTC'");
            sql.execute("SET LOCAL DateStyle='ISO, MDY'");
            sql.execute("SET LOCAL bytea_output='hex'");
            sql.execute("SET LOCAL extra_float_digits=3");
            sql.setFetchSize(100);
            try(var result=sql.executeQuery("SELECT pg_catalog.to_jsonb(r)::text FROM "+qualified(parent)+" r ORDER BY "
                    +keys+" LIMIT "+(MAX_ROWS+1))){
                while(result.next()){
                    byte[] value=result.getString(1).getBytes(StandardCharsets.UTF_8);
                    size+=value.length;
                    if(++count>MAX_ROWS||value.length>MAX_ROW_BYTES||size>MAX_DATA_BYTES)throw tooLarge();
                    digest.update(length.putInt(0,value.length).array());
                    digest.update(value);
                }
            }
        }
        return new Rows(count,HexFormat.of().formatHex(digest.digest()));
    }

    private static void configureCopy(Connection connection,TableSchema table)throws SQLException{
        if(table.columns.size()>64)throw tooLarge();
        try(var sql=connection.createStatement()){
            // Bound backend work even if the controller or its JDBC connection disappears.
            sql.execute("""
                    SELECT pg_catalog.set_config('statement_timeout',
                               LEAST(COALESCE(NULLIF(setting::int,0),25000),25000)::text,true)
                      FROM pg_catalog.pg_settings WHERE name='statement_timeout'
                    """);
            sql.execute("""
                    SELECT pg_catalog.set_config('work_mem',LEAST(setting::int,16384)::text,true)
                      FROM pg_catalog.pg_settings WHERE name='work_mem'
                    """);
        }
    }

    private static void save(Connection connection,String metadata,Cut cut,Evidence evidence,String prior)throws SQLException{
        String encoded=Codec.encode(evidence);
        if(encoded.length()>MAX_EVIDENCE_BYTES)throw changed();
        try(var sql=connection.createStatement()){
            sql.execute("ALTER TABLE "+metadata+" ADD COLUMN IF NOT EXISTS route_reshape_evidence VARCHAR("+MAX_EVIDENCE_BYTES+")");
        }
        try(var update=connection.prepareStatement("UPDATE "+metadata
                +" SET route_reshape_evidence=? WHERE pipeline_id=? AND subscription_id=? AND table_id=?"
                +" AND route_reshape_evidence IS NOT DISTINCT FROM ?")){
            update.setString(1,encoded);
            bind(update,cut,2);
            update.setString(5,prior);
            if(update.executeUpdate()!=1)throw changed();
        }
    }

    private static void bind(java.sql.PreparedStatement statement,Cut cut,int start)throws SQLException{
        statement.setString(start,cut.pipeline());
        statement.setString(start+1,cut.target());
        statement.setString(start+2,cut.table());
    }

    private static void validate(Cut cut,Evidence evidence,PostgresHashShards.Layout active,String parentObjects,int previous){
        validateLayout(evidence,active);
        if(!fingerprint(cut).equals(evidence.cut())||!parentObjects.equals(evidence.parentObjects())
                ||evidence.beforeOids().size()!=previous+1)throw changed();
    }

    private static void validateLayout(Evidence evidence,PostgresHashShards.Layout active){
        var old=evidence.beforeOids();
        var rows=evidence.rows();
        if(!sha256(evidence.cut())||!sha256(evidence.parentObjects())
                ||!active.hash().equals(evidence.layoutHash())||!active.relationIds().equals(evidence.afterOids())
                ||old==null||!supportedCounts(old.size()-1,active.relationIds().size()-1)||new HashSet<>(old).size()!=old.size()
                ||!active.relationIds().getFirst().equals(old.getFirst())
                ||old.stream().anyMatch(oid->oid==null||!oid.matches("[0-9]{1,10}"))
                ||old.subList(1,old.size()).stream().anyMatch(active.relationIds()::contains)
                ||rows==null||rows.count()<0||rows.count()>MAX_ROWS||!sha256(rows.sha256()))throw changed();
    }

    private static boolean supportedCounts(int previous,int current){
        return previous!=current&&TableRouting.validShardCount(previous)&&TableRouting.validShardCount(current);
    }
    private static boolean sha256(String value){return value!=null&&value.matches("[a-f0-9]{64}");}
    private static String fingerprint(Cut cut){return Codec.sha256(Codec.encode(cut));}
    private static IllegalStateException changed(){return new IllegalStateException("ROUTE_CUTOVER_RESHAPE_EVIDENCE_CHANGED");}
    private static IllegalStateException tooLarge(){return new IllegalStateException("ROUTE_CUTOVER_RESHAPE_COPY_LIMIT");}
}
