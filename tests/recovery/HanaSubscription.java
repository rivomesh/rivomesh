import java.sql.*;
import java.util.UUID;

/** Disposable HXE self-loop only. DDL success and virtual reads are not delivery evidence. */
class HanaSubscription {
    static void require(boolean ok, String message) {
        if (!ok) throw new IllegalStateException(message);
    }

    static String scalar(Statement s, String sql) throws SQLException {
        try (var rows = s.executeQuery(sql)) {
            require(rows.next(), "No result");
            String value = rows.getString(1);
            require(!rows.next(), "Expected a single result");
            return value;
        }
    }

    static void awaitValue(Statement s, String query, String expected) throws Exception {
        for (int i=0;i<60;i++) {
            if (expected.equals(scalar(s,query))) return;
            Thread.sleep(1000);
        }
        throw new IllegalStateException("Timeout waiting for replication");
    }

    // The agent runs on the test host and connects back to this disposable tenant only.
    static String sourceSql(String agent, int port, String secret) {
        if (agent == null) return "CREATE REMOTE SOURCE RM_HANA ADAPTER \"hanaodbc\" CONFIGURATION "+
                "'Driver=libodbcHDB.so;ServerNode=hxehost:39041;' WITH CREDENTIAL TYPE 'PASSWORD' "+
                "USING 'user=RM_SUB_SRC;password="+secret+"'";
        require(agent.matches("[A-Za-z][A-Za-z0-9_]{0,62}") && port>0 && port<=65535,"Invalid local agent");
        return """
                CREATE REMOTE SOURCE RM_HANA ADAPTER "HanaAdapter" AT LOCATION AGENT "%s"
                CONFIGURATION '<ConnectionProperties name="configurations">
                  <PropertyGroup name="database">
                    <PropertyEntry name="host">127.0.0.1</PropertyEntry>
                    <PropertyEntry name="port">%d</PropertyEntry>
                    <PropertyEntry name="schema">RM_SUB_SRC</PropertyEntry>
                  </PropertyGroup>
                  <PropertyGroup name="cdc_properties">
                    <PropertyEntry name="prefix">RMHX_</PropertyEntry>
                  </PropertyGroup>
                </ConnectionProperties>' WITH CREDENTIAL TYPE 'PASSWORD'
                USING '<CredentialEntry name="credential"><user>RM_SUB_SRC</user><password>%s</password></CredentialEntry>'
                """.formatted(agent,port,secret);
    }

    static void qualify(Connection db, Statement s, int port, String agent) throws Exception {
        String version = scalar(s,"SELECT VERSION FROM SYS.M_DATABASE");
        require(version.startsWith("2.00.089."),"Unexpected HXE image");
        System.out.println("version="+version);
        if (agent!=null) {
            require(agent.matches("[A-Za-z][A-Za-z0-9_]{0,62}"),"Invalid agent");
            require("1".equals(scalar(s,"SELECT COUNT(*) FROM SYS.AGENTS WHERE AGENT_NAME='"+agent+"'")),
                    "Expected registered agent");
            System.out.println("agentRegistration=PASS");
        }
        String adapter=agent==null ? "hanaodbc" : "HanaAdapter";
        require("1".equals(scalar(s,"SELECT COUNT(*) FROM SYS.ADAPTERS WHERE ADAPTER_NAME='"+adapter+"'")),
                "Missing adapter");
        System.out.println("adapter="+adapter);
        String secret = "Rw7"+UUID.randomUUID().toString().replace("-","");
        s.execute("CREATE USER RM_SUB_SRC PASSWORD \""+secret+"\" NO FORCE_FIRST_PASSWORD_CHANGE");
        s.execute("CREATE COLUMN TABLE RM_SUB_SRC.ORDERS(ID BIGINT PRIMARY KEY,N BIGINT NOT NULL)");
        s.execute("INSERT INTO RM_SUB_SRC.ORDERS VALUES(1,10)");
        s.execute(sourceSql(agent,port,secret));
        s.execute("CREATE VIRTUAL TABLE SYSTEM.RM_VIRTUAL AT \"RM_HANA\".\"<NULL>\".\"RM_SUB_SRC\".\"ORDERS\"");
        require("10".equals(scalar(s,"SELECT N FROM SYSTEM.RM_VIRTUAL WHERE ID=1")),"No source readback");
        System.out.println("virtualRead=PASS");
        s.execute("CREATE COLUMN TABLE SYSTEM.RM_REPLICA(ID BIGINT PRIMARY KEY,N BIGINT NOT NULL)");
        s.execute("CREATE REMOTE SUBSCRIPTION SYSTEM.RM_SUB ON SYSTEM.RM_VIRTUAL TARGET TABLE SYSTEM.RM_REPLICA");
        require("1".equals(scalar(s,"SELECT COUNT(*) FROM SYS.REMOTE_SUBSCRIPTIONS WHERE SUBSCRIPTION_NAME='RM_SUB'")),
                "No subscription metadata");
        System.out.println("registration=PASS");
        System.out.println("dpserver="+scalar(s,"SELECT COUNT(*) FROM SYS.M_SERVICES WHERE SERVICE_NAME='dpserver'"));
        System.out.println("agents="+scalar(s,"SELECT COUNT(*) FROM SYS.AGENTS"));
        s.execute("ALTER REMOTE SUBSCRIPTION SYSTEM.RM_SUB QUEUE");
        System.out.println("queue=PASS");
        s.execute("INSERT INTO SYSTEM.RM_REPLICA SELECT * FROM SYSTEM.RM_VIRTUAL");
        require("10".equals(scalar(s,"SELECT N FROM SYSTEM.RM_REPLICA WHERE ID=1")),"Invalid baseline");
        System.out.println("baseline=PASS");
        // Write after the copy, before distribution. A successful registration alone cannot cover this gap.
        s.execute("UPDATE RM_SUB_SRC.ORDERS SET N=11 WHERE ID=1");
        s.execute("ALTER REMOTE SUBSCRIPTION SYSTEM.RM_SUB DISTRIBUTE");
        System.out.println("distribute=PASS");
        awaitValue(s,"SELECT COUNT(*) FROM SYSTEM.RM_REPLICA WHERE ID=1 AND N=11","1");
        System.out.println("handoff=PASS");
        db.setAutoCommit(false);
        s.execute("INSERT INTO RM_SUB_SRC.ORDERS VALUES(99,99)");
        db.rollback();
        s.execute("INSERT INTO RM_SUB_SRC.ORDERS VALUES(2,20)");
        db.commit();
        awaitValue(s,"SELECT COUNT(*) FROM SYSTEM.RM_REPLICA WHERE ID=2 AND N=20","1");
        s.execute("UPDATE RM_SUB_SRC.ORDERS SET N=22 WHERE ID=2");
        s.execute("DELETE FROM RM_SUB_SRC.ORDERS WHERE ID=1");
        db.commit();
        awaitValue(s,"SELECT COUNT(*) FROM SYSTEM.RM_REPLICA WHERE ID=2 AND N=22","1");
        awaitValue(s,"SELECT COUNT(*) FROM SYSTEM.RM_REPLICA","1");
        require("0".equals(scalar(s,"SELECT COUNT(*) FROM SYSTEM.RM_REPLICA WHERE ID IN (1,99)")),"Unexpected replay");
        System.out.println("delivery=PASS");
    }

    public static void main(String[] args) throws Exception {
        Class.forName("com.sap.db.jdbc.Driver");
        String url="jdbc:sap://127.0.0.1:"+Integer.parseInt(args[0]);
        try (var db=DriverManager.getConnection(url,"SYSTEM",System.getenv("HXE_SECRET"));
             var s=db.createStatement()) {
            qualify(db,s,Integer.parseInt(args[0]),args.length==2?args[1]:null);
        } catch (SQLException error) {
            // Never echo JDBC statements or connection credentials.
            if (error.getMessage().contains("No agent or agent group specified"))
                System.out.println("blocker=NO_AGENT_OR_AGENT_GROUP");
            System.out.println("sqlCode="+error.getErrorCode());
            System.exit(2);
        }
    }
}
