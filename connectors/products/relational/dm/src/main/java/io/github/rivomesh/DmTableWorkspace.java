package io.github.rivomesh;

import io.github.rivomesh.JdbcTableWorkspace.Page;
import io.github.rivomesh.JdbcTableWorkspace.Profile;

public final class DmTableWorkspace {
    private DmTableWorkspace() {}
    static final Profile PROFILE=new Profile("DM","dm.jdbc.driver.DmDriver",
            "jdbc:dm://",5236,"DAMENG",
            "?connectTimeout=3000&socketTimeout=5000",true,Page.ROWNUM,
            "SELECT SYS_CONTEXT('USERENV','DB_NAME') FROM DUAL",
            """
                SELECT o.owner AS ws_owner,o.object_name AS ws_name,o.object_id AS ws_id
                FROM ALL_OBJECTS o WHERE o.object_type='TABLE' AND o.owner=USER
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
