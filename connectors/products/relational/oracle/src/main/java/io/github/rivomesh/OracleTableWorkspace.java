package io.github.rivomesh;

import io.github.rivomesh.JdbcTableWorkspace.Page;
import io.github.rivomesh.JdbcTableWorkspace.Profile;

public final class OracleTableWorkspace {
    private OracleTableWorkspace() {}
    static final Profile PROFILE=new Profile("ORACLE","oracle.jdbc.OracleDriver",
            "jdbc:oracle:thin:@//",1521,null,
            "",true,Page.ROWNUM,
            "SELECT SYS_CONTEXT('USERENV','CON_NAME') FROM SYS.DUAL",
            """
                SELECT o.owner AS ws_owner,o.object_name AS ws_name,o.object_id AS ws_id
                FROM ALL_OBJECTS o WHERE o.object_type='TABLE' AND o.owner=USER AND o.temporary='N' AND o.subobject_name IS NULL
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
