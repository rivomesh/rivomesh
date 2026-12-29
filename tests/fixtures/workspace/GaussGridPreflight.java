import io.github.rivomesh.GaussDbRestrictedQueryProvider;
import io.github.rivomesh.api.RestrictedJdbcQueryProvider.Endpoint;
import io.github.rivomesh.cdc.GaussTargetProfile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Set;
import java.util.HashSet;

/** WS-11. Explicitly selected disposable CN only. No source connection, DDL or row reads. */
public class GaussGridPreflight {
    private static final String CATALOG = """
        SELECT t.relname, d.pclocatortype::text, d.pcattnum::text, k.indkey::text, i.relkind::text, k.indisvalid AND k.indisready AND k.indisusable
        FROM pg_catalog.pg_class t JOIN pg_catalog.pg_namespace n ON n.oid=t.relnamespace
        JOIN pg_catalog.pgxc_class d ON d.pcrelid=t.oid
        LEFT JOIN pg_catalog.pg_index k ON k.indrelid=t.oid AND k.indisprimary
        LEFT JOIN pg_catalog.pg_class i ON i.oid=k.indexrelid
        WHERE n.nspname='ws021' AND t.relkind='r' AND t.relpersistence='p'
          AND t.relname IN ('single_key','tuple_key','no_key')
        """;

    static boolean eligible(Map<String,String> identity) {
        return "DISTRIBUTED".equals(identity.get("topology")) && Integer.parseInt(identity.get("dataNodes"))>=2
                && Integer.parseInt(identity.get("coordinators"))>=1;
    }

    static boolean shape(String table,String distribution,String primary,String kind,boolean usable) {
        if (primary!=null && (!"i".equals(kind) || !usable)) return false;
        if (!"1".equals(distribution)) return false;
        return switch(table) {
            case "single_key" -> "1".equals(primary);
            case "tuple_key" -> "1 2".equals(primary);
            case "no_key" -> primary==null;
            default -> false;
        };
    }

    public static void main(String[] args) throws Exception {
        if (args.length==1 && args[0].equals("--self-test")) {
            if (eligible(Map.of("topology","STANDALONE")) || eligible(Map.of("topology","DISTRIBUTED_DN"))
                    || eligible(Map.of("topology","DISTRIBUTED","coordinators","1","dataNodes","1"))
                    || !eligible(Map.of("topology","DISTRIBUTED","coordinators","1","dataNodes","2"))
                    || !shape("tuple_key","1","1 2","i",true) || shape("tuple_key","2","1 2","i",true) || shape("no_key","1","1","i",true)
                    || !shape("no_key","1",null,null,false) || !shape("single_key","1","1","i",true)
                    || shape("single_key","1","1","G",true) || shape("single_key","1","1","i",false))
                throw new AssertionError();
            System.out.println("PASS offline topology and key fixtures only");
            return;
        }
        if (args.length!=5 || !args[0].matches("[A-Za-z0-9.-]{1,253}") || !args[1].matches("[0-9]{1,5}")
                || !args[2].matches("ws021_[a-z0-9_]{1,48}") || !args[3].matches("ws021_[a-z0-9_]{1,48}")
                || !Files.isRegularFile(Path.of(args[4])) || System.getenv("WS021_TEST_PASSWORD")==null)
            throw new IllegalArgumentException("Expected test CN host, port, ws021_database, ws021_user and CA file");
        var endpoint=new Endpoint(args[0],Integer.parseInt(args[1]),args[2],args[3],System.getenv("WS021_TEST_PASSWORD"),
                args[4],"verify-full","workspace-test-catalog");
        try (var db=new GaussDbRestrictedQueryProvider().open(endpoint)) {
            db.setReadOnly(true);
            db.setAutoCommit(false);
            var identity=GaussTargetProfile.requireDistributed(db);
            if (!eligible(identity)) throw new AssertionError("Require dedicated distributed CN and at least two DNs");
            var seen=new HashSet<String>();
            try (var query=db.createStatement()) {
                query.setQueryTimeout(5);
                try (var rows=query.executeQuery(CATALOG)) {
                    while (rows.next()) {
                        if (!seen.add(rows.getString(1)) || !"H".equalsIgnoreCase(rows.getString(2))
                                || !shape(rows.getString(1),rows.getString(3),rows.getString(4),rows.getString(5),rows.getBoolean(6)))
                            throw new AssertionError("Unexpected fixture distribution or primary key");
                    }
                }
            } finally {
                db.rollback();
            }
            if (!seen.equals(Set.of("single_key","tuple_key","no_key"))) throw new AssertionError("Incomplete fixtures");
            System.out.println("Catalog only, writes unqualified. "+identity.get("version")+" DNs="+identity.get("dataNodes"));
        }
    }
}
