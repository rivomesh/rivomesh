package io.github.rivomesh;

import io.github.rivomesh.JdbcTableWorkspace.Page;
import io.github.rivomesh.JdbcTableWorkspace.Profile;

public final class Gbase8STableWorkspace {
    private Gbase8STableWorkspace() {}
    static final Profile PROFILE=new Profile("GBASE_8S","com.gbasedbt.jdbc.Driver",
            "jdbc:gbasedbt-sqli://",9088,null,
            ":GBASEDBTSERVER=gbase01;DB_LOCALE=zh_CN.utf8;CLIENT_LOCALE=zh_CN.utf8;DELIMIDENT=Y",false,Page.FIRST,
            "SELECT DBINFO('dbname') FROM systables WHERE tabid=1",
            """
                SELECT t.owner AS ws_owner,t.tabname AS ws_name,t.tabid AS ws_id
                FROM systables t WHERE t.tabtype='T' AND t.tabid>=1000 AND t.owner=USER AND (t.secpolicyid IS NULL OR t.secpolicyid=0)
            """,Gbase8sCatalog::primaryColumns);
    public static final class Reader extends JdbcTableWorkspace.Reader {
        public Reader() {super(PROFILE);}
    }
    public static final class Lineage extends JdbcTableWorkspace.Lineage {
        public Lineage() {super(PROFILE);}
    }
    public static final class Plan extends JdbcTableWorkspace.Plan {
        public Plan() {super(PROFILE);}
    }
    public static final class Writer extends JdbcTableWorkspace.Writer {
        public Writer() {super(PROFILE);}
    }
}
