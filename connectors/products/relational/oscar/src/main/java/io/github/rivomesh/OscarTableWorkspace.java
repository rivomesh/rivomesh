package io.github.rivomesh;

import io.github.rivomesh.JdbcTableWorkspace.Page;
import io.github.rivomesh.JdbcTableWorkspace.Profile;

public final class OscarTableWorkspace {
    private OscarTableWorkspace() {}
    static final Profile PROFILE=new Profile("OSCAR","com.oscar.Driver",
            "jdbc:oscar://",2003,null,
            "",true,Page.LIMIT,
            "SELECT current_database()",
            """
                SELECT n.nspname AS ws_owner,c.relname AS ws_name,c.oid AS ws_id
                FROM sys_class c JOIN sys_namespace n ON n.oid=c.relnamespace
                WHERE c.relkind='r' AND n.nspname=CURRENT_USER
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
