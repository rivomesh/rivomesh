import com.sap.db.jdbc.Driver;
import java.sql.DriverManager;

/** Catalog and driver simulation only. Native HANA qualification remains mandatory. */
class HanaDelivery {
    public static void main(String[] args) throws Exception {
        DriverManager.registerDriver(new Driver());
        try (var db = DriverManager.getConnection(Driver.URL); var sql = db.createStatement()) {
            sql.execute("CREATE SCHEMA SYS");
            sql.execute("CREATE VIEW SYS.M_DATABASE AS SELECT 'TENANT' DATABASE_NAME,'S01' SYSTEM_ID");
            sql.execute("CREATE VIEW SYS.SCHEMAS AS SELECT SCHEMA_NAME FROM INFORMATION_SCHEMA.SCHEMATA");
            sql.execute("""
                    CREATE VIEW SYS.TABLES AS SELECT TABLE_SCHEMA AS SCHEMA_NAME,TABLE_NAME,
                    'FALSE' AS IS_TEMPORARY,'FALSE' AS IS_USER_DEFINED_TYPE,'FALSE' AS IS_SYSTEM_TABLE,
                    'ROW' AS TABLE_TYPE FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_TYPE='BASE TABLE'
                    """);
            sql.execute("CREATE TABLE SYS.TRIGGERS(SUBJECT_TABLE_SCHEMA VARCHAR,SUBJECT_TABLE_NAME VARCHAR)");
            sql.execute("CREATE TABLE SYS.REFERENTIAL_CONSTRAINTS(SCHEMA_NAME VARCHAR,TABLE_NAME VARCHAR,"
                    + "REFERENCED_SCHEMA_NAME VARCHAR,REFERENCED_TABLE_NAME VARCHAR)");
        }
        JdbcDeliveryProbe.main(new String[]{"SAP_HANA","jdbc:sap://fixture:30015","fixture"});
    }
}
