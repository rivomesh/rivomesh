package io.github.rivomesh.fidelity;

import java.sql.*;
import java.util.*;
import static io.github.rivomesh.fidelity.JdbcImage.Kind.*;

public final class PostgresRows extends NativeRows {
    public PostgresRows() {
        super("POSTGRESQL", Set.of("PG"),
            Set.of("LOGICAL_REPLICATION"),
            Map.ofEntries(
                Map.entry("int2", INTEGER),
                Map.entry("int4", INTEGER),
                Map.entry("varchar", TEXT),
                Map.entry("numeric", DECIMAL),
                Map.entry("uuid", PG_TEXT),
                Map.entry("json", PG_TEXT),
                Map.entry("jsonb", PG_TEXT),
                Map.entry("enum", PG_TEXT),
                Map.entry("domain", PG_TEXT),
                Map.entry("_int4", PG_TEXT),
                Map.entry("timestamp", LOCAL),
                Map.entry("text", TEXT),
                Map.entry("bytea", BYTES),
                Map.entry("_text", PG_TEXT),
                Map.entry("timestamptz", PG_TEXT)));
    }

    @Override protected void validate(Descriptor field) {
        switch(field.nativeDefinition()) {
            case "enum" -> require(!field.parameters().getOrDefault("orderedLabels","").isBlank(),"ENUM_ORDER");
            case "domain" -> require(!field.parameters().getOrDefault("constraints","").isBlank(),"DOMAIN");
        }
    }

    /** PostgreSQL 17 native text I/O. No resolution of catalog-supplied SQL in the client. */
    public Description inspect(Connection db, String schema, String table, String routeRevision) throws SQLException {
        String sql="""
            SELECT c.oid,a.attname,t.typname,t.typtype,n.nspname,a.atttypmod,a.attnotnull,
                   a.attgenerated,pg_get_expr(d.adbin,d.adrelid),a.attcollation::regcollation::text,
                   (SELECT json_agg(e.enumlabel ORDER BY e.enumsortorder)::text FROM pg_enum e WHERE e.enumtypid=t.oid),
                   (SELECT json_agg(pg_get_constraintdef(x.oid) ORDER BY x.conname)::text FROM pg_constraint x WHERE x.contypid=t.oid),
                   format_type(t.typbasetype,t.typtypmod),t.typnotnull,
                   EXISTS(SELECT FROM pg_index i WHERE i.indrelid=c.oid AND i.indisprimary AND a.attnum=ANY(i.indkey)),
                   t.typdefault,current_setting('TimeZone'),current_setting('DateStyle'),current_setting('server_encoding')
              FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON c.oid=a.attrelid
              JOIN pg_namespace ns ON ns.oid=c.relnamespace JOIN pg_type t ON t.oid=a.atttypid
              JOIN pg_namespace n ON n.oid=t.typnamespace
              LEFT JOIN pg_attrdef d ON d.adrelid=c.oid AND d.adnum=a.attnum
             WHERE ns.nspname=? AND c.relname=? AND c.relkind='r' AND a.attnum>0 AND NOT a.attisdropped
             ORDER BY a.attnum
            """;
        try(var q=db.prepareStatement(sql)){
            q.setString(1,schema);
            q.setString(2,table);
            try(var r=q.executeQuery()){
                List<Descriptor> columns=new ArrayList<>();
                String identity=null;
                Map<String,String> settings=new TreeMap<>();
                while(r.next()){
                    identity=db.getCatalog()+"/"+r.getString(1);
                    settings.put("timezone",r.getString(17));
                    settings.put("dateStyle",r.getString(18));
                    settings.put("charset",r.getString(19));
                    var info=new TreeMap<String,String>();
                    info.put("required",r.getString(7));
                    info.put("key",r.getString(15));
                    info.put("collation",r.getString(10));
                    if(r.getString(9)!=null)info.put(r.getString(8).isEmpty()?"default":"generated",r.getString(9));
                    String type=r.getString(3);
                    switch(r.getString(4)){
                        case "e" -> {
                            type="enum";
                            info.put("orderedLabels",r.getString(11));
                        }
                        case "d" -> {
                            type="domain";
                            info.put("constraints",Objects.toString(r.getString(12),"[]"));
                            info.put("base",r.getString(13));
                            require(Set.of("integer","smallint","text").contains(r.getString(13)),"DOMAIN_BASE");
                            info.put("domainRequired",r.getString(14));
                            if(r.getString(16)!=null)info.put("domainDefault",r.getString(16));
                        }
                        case "b" -> require("pg_catalog".equals(r.getString(5)),"EXTENSION");
                        default -> throw invalid("UNKNOWN_TYPE");
                    }
                    if(type.equals("enum")||type.equals("domain")){
                        info.put("namespace",r.getString(5));
                        info.put("typeName",r.getString(3));
                    }
                    columns.add(column(r.getString(2),type,r.getString(6),info));
                }
                require(identity!=null,"MISSING_TABLE");
                return new Description(1,new Scope(product(),db.getMetaData().getDatabaseProductVersion(),
                        "PG","SINGLE",identity,routeRevision),
                        new Descriptor("ROW",table,"native-row-v1","ROW",settings,columns,"JDBC"));
            }
        }
    }
}
