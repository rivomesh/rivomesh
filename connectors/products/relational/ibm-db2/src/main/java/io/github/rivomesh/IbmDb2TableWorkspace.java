package io.github.rivomesh;

import io.github.rivomesh.JdbcTableWorkspace.Page;
import io.github.rivomesh.JdbcTableWorkspace.Profile;

public final class IbmDb2TableWorkspace {
    private IbmDb2TableWorkspace() {}
    static final Profile PROFILE=new Profile("IBM_DB2","com.ibm.db2.jcc.DB2Driver",
            "jdbc:db2://",50000,null,
            "",true,Page.FETCH,
            "VALUES CURRENT SERVER",
            """
                SELECT t.tabschema AS ws_owner,t.tabname AS ws_name,t.tableid AS ws_id
                FROM syscat.tables t WHERE t.type='T' AND t.owner=CURRENT_USER
            """);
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
