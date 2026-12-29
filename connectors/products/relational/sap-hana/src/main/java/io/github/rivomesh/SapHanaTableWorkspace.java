package io.github.rivomesh;

import io.github.rivomesh.JdbcTableWorkspace.Page;
import io.github.rivomesh.JdbcTableWorkspace.Profile;

public final class SapHanaTableWorkspace {
    private SapHanaTableWorkspace() {}
    static final Profile PROFILE=new Profile("SAP_HANA","com.sap.db.jdbc.Driver",
            "jdbc:sap://",30015,"HXE",
            "",true,Page.LIMIT,
            "SELECT DATABASE_NAME FROM SYS.M_DATABASE",
            """
                SELECT t.schema_name AS ws_owner,t.table_name AS ws_name,t.table_oid AS ws_id
                FROM SYS.TABLES t
                WHERE t.is_system_table='FALSE' AND t.is_temporary='FALSE' AND t.is_user_defined_type='FALSE'
                AND t.table_type IN ('ROW','COLUMN') AND t.schema_name=CURRENT_USER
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
