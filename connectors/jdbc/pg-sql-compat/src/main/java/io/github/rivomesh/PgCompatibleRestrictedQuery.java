package io.github.rivomesh;

import io.github.rivomesh.api.RestrictedJdbcQueryProvider;
import java.net.URI;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.*;
import java.util.stream.Stream;

/** Saved logins only. Never pass user SQL to the vendor driver. */
public abstract class PgCompatibleRestrictedQuery implements RestrictedJdbcQueryProvider, RestrictedJdbcQueryProvider.Dialect {
    private final String product, prefix, driver;
    private final String relations;
    private final String conditions;
    private final int port;
    private final PgCompatibleSnapshotProvider.Admission admission;

    protected PgCompatibleRestrictedQuery(String product, String prefix, String driver, int port,
                                          PgCompatibleSnapshotProvider.Admission admission, String ordinary) {
        this.product = product;
        this.prefix = prefix;
        this.driver = driver;
        this.port = port;
        this.admission = admission;
        conditions = """
                WHERE c.relkind='r' AND n.nspname NOT IN ('information_schema','sys','sys_catalog')
                  AND n.nspname NOT LIKE 'pg!_%' ESCAPE '!'
                  AND pg_catalog.has_schema_privilege(n.oid,'USAGE')
                  AND pg_catalog.has_table_privilege(c.oid,'SELECT')
                  AND NOT c.relhasrules AND NOT c.relhastriggers
                  AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_inherits i WHERE i.inhrelid=c.oid OR i.inhparent=c.oid)
                """ + " AND (" + ordinary + ") ";
        relations = relations("");
    }

    final String relations(String joins) {
        return " FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace "
                + joins + " " + conditions;
    }

    @Override public String product() { return product; }
    @Override public boolean connectionRolesOnly() { return true; }
    @Override public boolean supportsIndependentProfile() { return false; }
    @Override public boolean supportsSavedQueries() { return true; }
    @Override public Dialect dialect() { return this; }
    @Override public TrustFormat trustFormat() { return TrustFormat.KEYSTORE; }
    @Override public boolean queryTimedOut(SQLException error) { return "57014".equals(error.getSQLState()); }

    @Override public Address address(String url) {
        if (url != null && url.startsWith(prefix)) {
            var uri = URI.create(url.substring(5));
            if (uri.getHost()!=null && uri.getRawUserInfo()==null && uri.getRawQuery()==null
                    && uri.getRawFragment()==null && uri.getPort()!=0 && uri.getPort()<=65535
                    && uri.getRawPath().matches("/[A-Za-z_][A-Za-z_0-9]{0,62}"))
                return new Address(uri.getHost(),uri.getPort()<0 ? port : uri.getPort(),uri.getRawPath().substring(1),"disable");
        }
        throw new IllegalArgumentException("CONNECTION_QUERY_PROFILE_ENDPOINT_UNSUPPORTED");
    }

    @Override public Connection open(Endpoint endpoint) throws SQLException {
        throw new java.sql.SQLFeatureNotSupportedException("Vendor JDBC access required");
    }

    @Override public Connection open(Endpoint endpoint, Transport transport) throws SQLException {
        return session(endpoint,transport,true);
    }

    final Connection session(Endpoint endpoint, Transport transport, boolean readOnly) throws SQLException {
        if (!"disable".equals(endpoint.sslMode()) || transport.trustStorePath()!=null || endpoint.rootCertificatePath()!=null)
            throw new SQLException("Unsupported connection transport");
        String url = prefix + endpoint.host() + ":" + endpoint.port() + "/" + endpoint.database();
        savedAddress(url);
        var db = transport.jdbc().open(driver,url,endpoint.login(),endpoint.credential(),
                Map.of("connectTimeout","5","socketTimeout","15"));
        try {
            try (var s=db.createStatement()) {
                s.setQueryTimeout(5);
                s.execute("SET search_path TO pg_catalog");
            }
            admission.check(db);
            db.setAutoCommit(false);
            try (var s=db.createStatement()) {
                s.setQueryTimeout(5);
                if (readOnly) s.execute("SET TRANSACTION READ ONLY");
                try (var r=s.executeQuery("SELECT current_database(),session_user,current_user,current_setting('transaction_read_only')")) {
                    if (!r.next() || !endpoint.database().equals(r.getString(1)) || !endpoint.login().equals(r.getString(2))
                            || !endpoint.login().equals(r.getString(3)) || !(readOnly ? "on" : "off").equals(r.getString(4)))
                        throw new SQLException("Restricted session mismatch");
                }
            }
            return db;
        } catch (SQLException | RuntimeException failure) {
            db.close();
            throw failure;
        }
    }

    @Override public List<String> querySchemas(Connection db) throws SQLException {
        var schemas = new ArrayList<String>();
        try (var s=db.prepareStatement("SELECT DISTINCT n.nspname "+relations+"ORDER BY 1 LIMIT 256")) {
            s.setQueryTimeout(5);
            try (var r=s.executeQuery()) {
                while (r.next()) if (RestrictedJdbcQueryProvider.catalogIdentifier(r.getString(1))) schemas.add(r.getString(1));
            }
        }
        return List.copyOf(schemas);
    }

    @Override public List<QueryTable> queryTables(Connection db,String schema) throws SQLException {
        return queryTables(db,schema,null);
    }

    @Override public List<QueryTable> queryTables(Connection db,String schema,String table) throws SQLException {
        if (!RestrictedJdbcQueryProvider.catalogIdentifier(schema)) return List.of();
        String sql="SELECT v.relname,a.attname,a.atttypid FROM pg_catalog.pg_attribute a JOIN (SELECT c.oid,c.relname "
                +relations+"AND n.nspname=?"+(table==null ? "" : " AND c.relname=?")
                +") v ON v.oid=a.attrelid WHERE a.attnum>0 AND NOT a.attisdropped ORDER BY v.relname,a.attnum LIMIT 4096";
        var tables = new LinkedHashMap<String,List<Column>>();
        try (var s=db.prepareStatement(sql)) {
            s.setQueryTimeout(5);
            s.setString(1,schema);
            if (table!=null) s.setString(2,table);
            try (var r=s.executeQuery()) {
                while (r.next()) {
                    String name=r.getString(1), column=r.getString(2);
                    if (!RestrictedJdbcQueryProvider.catalogIdentifier(name)
                            || !RestrictedJdbcQueryProvider.catalogIdentifier(column)) continue;
                    Type type=switch(r.getInt(3)) {
                        case 16 -> Type.BOOLEAN;
                        case 20 -> Type.BIGINT;
                        case 23 -> Type.INTEGER;
                        case 25,1043 -> Type.TEXT;
                        default -> null;
                    };
                    if (type!=null) tables.computeIfAbsent(name,k->new ArrayList<>()).add(new Column(column,type,false));
                }
            }
        }
        return tables.entrySet().stream().map(e->new QueryTable(schema,e.getKey(),List.copyOf(e.getValue()))).toList();
    }

    private static String relation(Select select) {
        return "ONLY \""+select.schema()+"\".\""+select.table()+"\"";
    }
    @Override public String compile(Select select) {
        var projection=select.columns().stream().map(column->{
            if (column.redacted()) return "NULL";
            String ref="q.\""+column.name()+"\"";
            return column.type()==Type.TEXT ? "pg_catalog.left("+ref+","+(select.textCodePoints()+1)+")"
                    : "CAST("+ref+" AS text)";
        }).toList();
        var predicates=select.predicates().stream().map(c->"q.\""+c.name()+"\"=?").toList();
        return "SELECT "+String.join(",",projection)+" FROM "+relation(select)+" q"
                +(predicates.isEmpty() ? "" : " WHERE "+String.join(" AND ",predicates))+" LIMIT ?";
    }

    @Override public boolean secure(Connection db,StatementUse statements,String database,String login,Select select)
            throws SQLException {
        try (var lock=db.prepareStatement("LOCK TABLE "+relation(select)+" IN ACCESS SHARE MODE NOWAIT")) {
            statements.use(lock);
            lock.execute();
        }
        var tables=queryTables(db,select.schema(),select.table());
        return tables.size()==1 && Stream.concat(select.columns().stream(),select.predicates().stream())
                .allMatch(tables.getFirst().columns()::contains);
    }
}
