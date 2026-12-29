package io.github.rivomesh;

import io.github.rivomesh.api.JdbcWorkspaceWriteProvider;
import io.github.rivomesh.api.RestrictedJdbcQueryProvider.Endpoint;
import io.github.rivomesh.cdc.Codec;
import io.github.rivomesh.cdc.GaussTargetProfile;
import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.*;

import static io.github.rivomesh.PgWorkspaceStatements.*;

/** Connection-account grid writes on verified distributed CNs. No raw SQL or DDL. */
public final class GaussDbGridWriter implements JdbcWorkspaceWriteProvider {
    @FunctionalInterface interface Session { Connection open(Endpoint endpoint) throws SQLException; }
    private final Session session;
    public GaussDbGridWriter() { this(new GaussDbRestrictedQueryProvider()::open); }
    GaussDbGridWriter(Session session) { this.session=session; }

    static final String CATALOG = """
        SELECT db.oid,c.oid,c.relfilenode,a.attname,a.atttypid,k.attname,
               a.attnum,a.attnotnull,a.atttypmod,a.attcollation,c.relowner,c.reloptions,
               i.indexrelid,x.pcattnum,x.pgroup,x.nodeoids,pg_catalog.current_setting('sql_compatibility'),
               pg_catalog.current_database(),session_user,
               (SELECT f.adbin::text FROM pg_catalog.pg_attrdef f WHERE f.adrelid=c.oid AND f.adnum=a.attnum),
               (SELECT pg_catalog.string_agg(j.indexrelid::text || ':' || j.indkey::text || ':' || j.indclass::text,
                       ',' ORDER BY j.indexrelid) FROM pg_catalog.pg_index j WHERE j.indrelid=c.oid),
               EXISTS (SELECT 1 FROM pg_catalog.pg_index gi
                       JOIN pg_catalog.pg_class g ON g.oid=gi.indexrelid
                       WHERE gi.indrelid=c.oid AND g.relkind='G' AND gi.indkey[0]=a.attnum)
        FROM pg_catalog.pg_class c
        JOIN pg_catalog.pg_database db ON db.datname=pg_catalog.current_database()
        JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
        JOIN pg_catalog.pgxc_class x ON x.pcrelid=c.oid
        JOIN pg_catalog.pg_constraint pk ON pk.conrelid=c.oid AND pk.contype='p'
        JOIN pg_catalog.pg_index i ON i.indexrelid=pk.conindid AND i.indrelid=c.oid
        JOIN pg_catalog.pg_class idx ON idx.oid=i.indexrelid
        JOIN pg_catalog.pg_am am ON am.oid=idx.relam
        JOIN pg_catalog.pg_attribute k ON k.attrelid=c.oid AND k.attnum=i.indkey[0]
        JOIN pg_catalog.pg_opclass op ON op.oid=i.indclass[0] AND op.opcintype=k.atttypid
        JOIN pg_catalog.pg_attribute a ON a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped
        WHERE n.nspname=? AND c.relname=? AND c.oid>=16384 AND (n.oid>=16384 OR n.nspname='public')
          AND n.nspname !~ '^(pg_|dbe_)' AND n.nspname NOT IN ('information_schema','sys','blockchain','cstore','snapshot','sqladvisor')
          AND NOT n.nspblockchain AND n.in_redistribution='n' AND x.redistributed='n'
          AND x.pclocatortype='H' AND x.pcattnum::text=i.indkey::text
          AND c.relkind='r' AND c.relpersistence='p' AND c.parttype='n' AND c.relfilenode<>0
          AND NOT c.relisshared AND NOT c.relhasoids AND NOT c.relhasrules AND NOT c.relhassubclass
          AND 'orientation=row'=ANY(c.reloptions)
          AND NOT EXISTS (SELECT 1 FROM pg_catalog.unnest(c.reloptions) opt
                          WHERE opt LIKE 'storage_type=%' AND opt<>'storage_type=astore')
          AND NOT COALESCE('enable_rowsecurity=true'=ANY(c.reloptions),false)
          AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_rlspolicy r WHERE r.polrelid=c.oid)
          AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_inherits h WHERE h.inhrelid=c.oid OR h.inhparent=c.oid)
          AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_trigger t WHERE t.tgrelid=c.oid)
          AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_attrdef f WHERE f.adrelid=c.oid
                          AND NOT (f.adnum=k.attnum AND pg_catalog.pg_get_expr(f.adbin,f.adrelid)
                                   ~ '^nextval[(]''[a-z_][a-z0-9_]*[.][a-z_][a-z0-9_]*''::regclass[)]$')
                          AND pg_catalog.pg_get_expr(f.adbin,f.adrelid) !~ '^(-?[0-9]+|[(]-?[0-9]+[)]::(bigint|smallint|integer)|''[a-zA-Z0-9_]+''::character varying|pg_systimestamp[(][)])$')
          AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_constraint u WHERE (u.conrelid=c.oid OR u.confrelid=c.oid) AND u.oid<>pk.oid
                          AND NOT (u.contype='u' AND u.conrelid=c.oid AND u.confrelid=0
                                   AND u.convalidated AND NOT u.consoft AND NOT u.condeferrable
                                   AND EXISTS (SELECT 1 FROM pg_catalog.pg_index ux
                                       WHERE ux.indexrelid=u.conindid AND ux.indrelid=c.oid AND ux.indisunique
                                         AND ux.indnkeyatts=1 AND u.conkey::text='{'||ux.indkey[0]::text||'}')))
          AND NOT EXISTS (
              SELECT 1 FROM pg_catalog.pg_index j
              WHERE j.indrelid=c.oid AND j.indexrelid<>i.indexrelid AND NOT EXISTS (
                  SELECT 1 FROM pg_catalog.pg_class b JOIN pg_catalog.pg_am m ON m.oid=b.relam
                  JOIN pg_catalog.pg_opclass o ON o.oid=j.indclass[0]
                  JOIN pg_catalog.pg_attribute z ON z.attrelid=c.oid AND z.attnum=j.indkey[0]
                  WHERE b.oid=j.indexrelid AND j.indisvalid AND j.indisready AND j.indisusable
                    AND j.indnkeyatts=1 AND j.indpred IS NULL AND j.indexprs IS NULL
                    AND z.attnum>0 AND NOT z.attisdropped AND o.opcnamespace=11
                    AND ((b.relkind='i' AND m.amname='btree' AND NOT j.indisunique AND j.indnatts=1
                          AND o.opcintype=z.atttypid AND o.opcname IN ('int4_ops','int8_ops'))
                      OR (b.relkind='G' AND m.amname='ubtree' AND j.indisunique AND j.indimmediate
                          AND j.indnatts=5 AND j.indkey::text=z.attnum::text||' -11 -1 -3 -5'
                          AND j.indcollation[0]=z.attcollation AND z.atttypid=1043
                          AND o.opcintype=25 AND o.opcname='text_ops'
                          AND EXISTS (SELECT 1 FROM pg_catalog.pg_constraint uq
                                      WHERE uq.conrelid=c.oid AND uq.contype='u' AND uq.conindid=j.indexrelid)))))
          AND NOT pk.consoft AND NOT pk.condeferrable AND pk.convalidated
          AND idx.relkind='i' AND i.indisprimary AND i.indisunique AND i.indimmediate
          AND i.indisvalid AND i.indisready AND i.indisusable AND i.indnatts=1 AND i.indnkeyatts=1
          AND k.attnotnull AND k.atttypid IN (20,23) AND am.amname='btree'
          AND op.opcnamespace=11 AND op.opcname IN ('int4_ops','int8_ops')
          AND pg_catalog.current_setting('sql_compatibility') IN ('PG','MYSQL')
          AND pg_catalog.current_setting('server_encoding')='UTF8' AND NOT pg_catalog.pg_is_in_recovery()
        ORDER BY a.attnum LIMIT 65
        """;

    @Override public String product() { return "GAUSSDB"; }
    @Override public boolean gridOnly() { return true; }
    @Override public boolean supportsBatch() { return true; }
    @Override public boolean supportsDelete() { return true; }
    @Override public boolean supportsDdl() { return false; }
    @Override public Identity inspect(Endpoint endpoint, Table table, boolean ddl) { throw rejected(); }
    @Override public Outcome execute(Endpoint endpoint, Table table, Identity identity, Column ddl,
                                     Change change, BeforeCommit guard) { throw rejected(); }

    static Identity identify(Connection db, Table table, Endpoint endpoint) throws SQLException {
        return identify(db,table,endpoint,new HashMap<>(),new HashSet<>());
    }

    static Identity identify(Connection db, Table table, Endpoint endpoint, Map<String,String> casts, Set<String> insertOnly) throws SQLException {
        Map<String,String> topology;
        try { topology = GaussTargetProfile.requireDistributed(db); }
        catch (IllegalStateException invalid) { throw rejected(); }
        if (Integer.parseInt(topology.get("dataNodes"))<2 || table.fields().containsKey(table.key())) throw rejected();
        var fingerprint = new StringBuilder(topology.get("version"));
        var columns = new HashMap<String,Integer>();
        Identity relation = null;
        try (var query=prepare(db,CATALOG)) {
            query.setString(1,table.schema());
            query.setString(2,table.name());
            try (var rows=query.executeQuery()) {
                while (rows.next()) {
                    var current=new Identity(rows.getString(1),rows.getString(2),rows.getString(3),null);
                    if (relation!=null && !relation.equals(current) || !table.key().equals(rows.getString(6))
                            || endpoint!=null && (!endpoint.database().equals(rows.getString(18))
                            || !endpoint.login().equals(rows.getString(19)))) throw rejected();
                    relation=current;
                    if (rows.getBoolean(22)) insertOnly.add(rows.getString(4));
                    int oid=rows.getInt(5);
                    if (oid==1009) {
                        casts.put(rows.getString(4),"text[]");
                        oid=25;
                    } else if (oid==3969 || oid==3802) {
                        casts.put(rows.getString(4),oid==3969?"nvarchar2":"jsonb");
                        oid=25;
                    } else if (oid==21 || oid==1114) {
                        casts.put(rows.getString(4),oid==21?"int2":"timestamp");
                        oid=oid==21?23:25;
                    }
                    if (oid!=20 && oid!=23 && oid!=25 && oid!=1043 || columns.size()>=64
                            || columns.put(rows.getString(4),oid==1043?25:oid)!=null) throw rejected();
                    for (int i=4;i<=21;i++) {
                        String value=rows.getString(i);
                        fingerprint.append('|').append(value==null?-1:value.length()).append(':').append(value);
                    }
                }
            }
        }
        if (relation==null || !columns.equals(oids(table))) throw rejected();
        return new Identity(relation.database(),relation.table(),relation.storage(),Codec.sha256(fingerprint.toString()));
    }

    static void validate(Table table, List<Change> changes) {
        if (changes.isEmpty() || changes.size()>16 || table.fields().containsKey(table.key())) throw rejected();
        var keys=new HashSet<Long>();
        for (var change:changes) {
            var key=change.key();
            if (key==null || !key.isIntegralNumber() || !key.canConvertToLong()
                    || !(table.keyType()==Type.BIGINT || table.keyType()==Type.INTEGER && key.canConvertToInt())
                    || !keys.add(key.longValue())) throw rejected();
            var fields=table.fields().keySet();
            var values=change.values().keySet();
            var expected=change.expected().keySet();
            boolean valid=switch(change.operation()) {
                case INSERT -> expected.isEmpty() && values.equals(fields);
                case UPDATE -> !values.isEmpty() && fields.containsAll(values) && expected.equals(fields);
                case DELETE -> table.allowDelete() && values.isEmpty() && expected.equals(fields);
                default -> false;
            };
            if (!valid) throw rejected();
        }
    }

    @Override public Outcome executeGrid(Endpoint endpoint, Table table, Identity identity, List<Change> changes,
                                         BeforeCommit guard) {
        validate(table,changes);
        var execution=new Execution(changes.size()>1);
        Connection db=null;
        boolean committing=false;
        try {
            db=session.open(endpoint);
            beginRestricted(db);
            verify(db,endpoint,table,identity);
            statement(db,"LOCK TABLE ONLY "+qualified(table)+" IN SHARE ROW EXCLUSIVE MODE NOWAIT");
            // All INSERT fields are explicit. No server default is evaluated by the grid.
            var casts = new HashMap<String,String>();
            var insertOnly = new HashSet<String>();
            if (!identify(db,table,endpoint,casts,insertOnly).equals(identity)) throw new Rejection("WORKSPACE_WRITE_DESTINATION_CHANGED");
            for (var change:changes)
                if (change.operation()==Operation.UPDATE && !Collections.disjoint(change.values().keySet(),insertOnly))
                    throw rejected();
            for (var change:changes) execution.apply(db,mutation(table,change,casts));
            for (var change:changes) verifyStoredRow(db,table,change,casts);
            verify(db,endpoint,table,identity);
            guard.verify();
            committing=true;
            db.commit();
            return execution.outcome(State.COMMITTED,"WORKSPACE_WRITE_COMMITTED",null);
        } catch (SQLException failure) {
            var detail=new SqlFailure(failure.getSQLState(),null,null,null,null,null);
            return committing ? execution.outcome(State.OUTCOME_UNKNOWN,"WORKSPACE_WRITE_OUTCOME_UNKNOWN",detail)
                    : execution.outcome(State.ROLLED_BACK,outcomeCode(failure),detail);
        } catch (Rejection failure) {
            String code=switch(failure.getMessage()) {
                case "WORKSPACE_WRITE_ROW_CHANGED", "WORKSPACE_WRITE_DESTINATION_CHANGED",
                     "WORKSPACE_WRITE_PROFILE_REJECTED" -> failure.getMessage();
                default -> "WORKSPACE_WRITE_REAUTHORIZATION_FAILED";
            };
            return execution.outcome(State.ROLLED_BACK,code,null);
        } catch (IOException failure) {
            return execution.outcome(State.ROLLED_BACK,"WORKSPACE_WRITE_REAUTHORIZATION_FAILED",null);
        } finally {
            if (!committing) rollback(db);
            if (db!=null) try { db.close(); } catch (SQLException ignored) { }
        }
    }

    // Compatibility modes may coerce values without reporting a JDBC failure.
    // Compare the final row with the approved values before releasing the lock.
    private static void verifyStoredRow(Connection db, Table table, Change change, Map<String,String> casts) throws SQLException {
        var names=new ArrayList<String>();
        names.add(table.key());
        names.addAll(table.fields().keySet().stream().sorted().toList());
        var projection=String.join(",",names.stream().map(PgWorkspaceStatements::quote).toList());
        // Compare normalized JSON and array literals using the same type and session as the write.
        var normalizedFields=names.stream().filter(n->change.values().containsKey(n)
                && ("jsonb".equals(casts.get(n)) || "text[]".equals(casts.get(n)))).toList();
        for(String name:normalizedFields)projection+=",?::pg_catalog."+casts.get(name)+"::pg_catalog.text";
        var sql="SELECT "+projection+" FROM ONLY "+qualified(table)+" WHERE "+quote(table.key())
                +" OPERATOR(pg_catalog.=) ?::pg_catalog."+nativeType(table.keyType())+" LIMIT 2";
        try (var statement=prepare(db,sql)) {
            int parameter=1;
            for (String name:normalizedFields) {
                var approved=change.values().get(name);
                statement.setString(parameter++,approved.isNull()?null:approved.asText());
            }
            if (table.keyType()==Type.INTEGER) statement.setInt(parameter,change.key().intValue());
            else statement.setLong(parameter,change.key().longValue());
            try (var rows=statement.executeQuery()) {
                if (change.operation()==Operation.DELETE) {
                    if (rows.next()) throw new Rejection("WORKSPACE_WRITE_ROW_CHANGED");
                    return;
                }
                if (!rows.next()) throw new Rejection("WORKSPACE_WRITE_ROW_CHANGED");
                for (int i=0;i<names.size();i++) {
                    String name=names.get(i);
                    var value=i==0 ? change.key() : change.values().getOrDefault(name,change.expected().get(name));
                    int normalized=normalizedFields.indexOf(name);
                    String expected=normalized>=0 ? rows.getString(names.size()+normalized+1)
                            : value.isNull()?null:value.asText();
                    if (!Objects.equals(expected,rows.getString(i+1)))
                        throw new Rejection("WORKSPACE_WRITE_ROW_CHANGED");
                }
                if (rows.next()) throw new Rejection("WORKSPACE_WRITE_ROW_CHANGED");
            }
        }
    }

    private static void verify(Connection db, Endpoint endpoint, Table table, Identity identity) throws SQLException {
        if (!identify(db,table,endpoint).equals(identity)) throw new Rejection("WORKSPACE_WRITE_DESTINATION_CHANGED");
    }
}
