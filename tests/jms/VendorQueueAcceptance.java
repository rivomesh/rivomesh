import javax.jms.Connection;
import javax.jms.ConnectionFactory;
import javax.jms.DeliveryMode;
import javax.jms.JMSException;
import javax.jms.JMSSecurityException;
import javax.jms.Message;
import javax.jms.Session;
import javax.jms.TextMessage;
import javax.naming.Context;
import javax.naming.InitialContext;
import java.util.Hashtable;
import java.util.Objects;
import java.util.UUID;

/** Tests a vendor's JMS 1.1 queue contract on an empty, dedicated acceptance queue. */
public final class VendorQueueAcceptance {
    private final ConnectionFactory factory;
    private final String queue;

    private VendorQueueAcceptance(ConnectionFactory factory, String queue) {
        this.factory = factory;
        this.queue = queue;
    }

    public static void main(String[] args) {
        try {
            var factory = factory();
            var probe = new VendorQueueAcceptance(factory, required("RIVOMESH_JMS_TEST_QUEUE"));
            probe.run(args);
        } catch (Exception | LinkageError failure) {
            String detail = failure instanceof AssertionFailure ? failure.getMessage() : failure.getClass().getSimpleName();
            if (failure instanceof JMSException jms && jms.getErrorCode() != null
                    && jms.getErrorCode().matches("[A-Z0-9_]{1,32}")) detail += " " + jms.getErrorCode();
            System.err.println("VENDOR_JMS_ACCEPTANCE_FAILED " + detail);
            System.exit(1);
        }
    }

    private static ConnectionFactory factory() throws Exception {
        String endpoint = required("RIVOMESH_JMS_ENDPOINT");
        String jndiFactory = System.getenv("RIVOMESH_JMS_JNDI_FACTORY");
        if (jndiFactory == null) {
            var vendorFactory = Class.forName(System.getenv().getOrDefault(
                    "RIVOMESH_JMS_FACTORY", "com.primeton.pmq.PMQConnectionFactory"));
            return (ConnectionFactory) vendorFactory.getConstructor(String.class).newInstance(endpoint);
        }
        var options = new Hashtable<String, String>();
        options.put(Context.INITIAL_CONTEXT_FACTORY, jndiFactory);
        options.put(Context.PROVIDER_URL, endpoint);
        String principal = System.getenv("RIVOMESH_JMS_JNDI_USER");
        if (principal != null) {
            options.put(Context.SECURITY_PRINCIPAL, principal);
            options.put(Context.SECURITY_CREDENTIALS, required("RIVOMESH_JMS_JNDI_PASSWORD"));
        }
        var context = new InitialContext(options);
        try {
            return (ConnectionFactory) context.lookup(required("RIVOMESH_JMS_JNDI_NAME"));
        } finally {
            context.close();
        }
    }

    private void run(String[] args) throws Exception {
        var source = new Credentials("SOURCE");
        var sink = new Credentials("SINK");
        String failedPassword = System.getenv("RIVOMESH_JMS_TEST_BAD_PASSWORD");
        if (failedPassword != null) {
            rejectWrongCredential(source, failedPassword);
            rejectWrongCredential(sink, failedPassword);
            System.out.println("VENDOR_JMS_WRONG_CREDENTIAL_REJECTED");
        }

        String mode = args.length == 0 ? "roundtrip" : args[0];
        String body = "rivomesh-probe-" + (args.length == 0 ? UUID.randomUUID() : required("RIVOMESH_JMS_TEST_EVENT"));
        if ("publish".equals(mode) && args.length == 1) {
            System.out.println("VENDOR_JMS_COMMITTED_ID " + publish(source, sink, body));
            return;
        }
        if ("consume".equals(mode) && args.length == 2) {
            confirm(source, body, args[1]);
            return;
        }
        require(args.length == 0, "USE_PUBLISH_OR_CONSUME_MESSAGE_ID");
        confirm(source, body, publish(source, sink, body));
    }

    private String publish(Credentials source, Credentials sink, String body) throws Exception {
        Connection writer = open(sink);
        try {
            var session = writer.createSession(true, Session.SESSION_TRANSACTED);
            var destination = session.createQueue(queue);
            // Browse before publishing; do not drain or alter a queue containing other data.
            Connection reader = open(source);
            try {
                var browse = reader.createSession(false, Session.AUTO_ACKNOWLEDGE);
                require(!browse.createBrowser(browse.createQueue(queue)).getEnumeration().hasMoreElements(),
                        "DEDICATED_TEST_QUEUE_MUST_BE_EMPTY");
            } finally {
                reader.close();
            }
            var producer = session.createProducer(destination);
            producer.setDeliveryMode(DeliveryMode.PERSISTENT);
            producer.send(session.createTextMessage(body + "-rolled-back"));
            session.rollback();
            Message committed = session.createTextMessage(body);
            producer.send(committed);
            String id = committed.getJMSMessageID();
            require(id != null && !id.isBlank(), "PERSISTENT_MESSAGE_ID_REQUIRED");
            session.commit();
            return id;
        } finally {
            writer.close();
        }
    }

    private void confirm(Credentials source, String body, String id) throws Exception {
        receive(source, body, id, false);
        receive(source, body, id, true);
        System.out.println("VENDOR_JMS_PERSISTENT_COMMIT_ROLLBACK_RECONNECT_AND_ACK_OK");
    }

    private Connection open(Credentials login) throws JMSException {
        Connection connection = factory.createConnection(login.user, login.password);
        try {
            connection.start();
            return connection;
        } catch (JMSException rejected) {
            try { connection.close(); } catch (JMSException closing) { rejected.addSuppressed(closing); }
            throw rejected;
        }
    }

    private void rejectWrongCredential(Credentials login, String password) throws JMSException {
        require(!Objects.equals(password, login.password), "INVALID_TEST_PASSWORD_MUST_DIFFER");
        try {
            Connection rejected = open(new Credentials(login.user, password));
            try { throw new AssertionFailure("INCORRECT_CREDENTIAL_ACCEPTED"); }
            finally { rejected.close(); }
        } catch (JMSSecurityException expected) {
            // A connection failure alone does not establish authentication rejection.
        }
    }

    private void receive(Credentials source, String body, String id, boolean redelivery) throws Exception {
        Connection reader = open(source);
        try {
            var session = reader.createSession(true, Session.SESSION_TRANSACTED);
            var consumer = session.createConsumer(session.createQueue(queue));
            Message message = consumer.receive(10_000);
            if (!(message instanceof TextMessage text)) throw new AssertionFailure("COMMITTED_TEXT_MISSING");
            require(body.equals(text.getText()), "COMMITTED_BODY_CHANGED");
            require(id.equals(text.getJMSMessageID()), "NATIVE_REDELIVERY_ID_CHANGED");
            require(text.getJMSDeliveryMode() == DeliveryMode.PERSISTENT, "PERSISTENT_DELIVERY_MODE_CHANGED");
            if (redelivery) {
                require(text.getJMSRedelivered(), "REDELIVERY_FLAG_MISSING");
                session.commit();
                require(consumer.receive(500) == null, "UNEXPECTED_EXTRA_MESSAGE");
            } else {
                session.rollback();
            }
        } finally {
            reader.close();
        }
    }

    private record Credentials(String user, String password) {
        Credentials(String role) {
            this(required("RIVOMESH_JMS_" + role + "_USER"), required("RIVOMESH_JMS_" + role + "_PASSWORD"));
        }
    }

    private static String required(String variable) {
        String value = System.getenv(variable);
        if (value == null || value.isBlank()) throw new AssertionFailure(variable + "_REQUIRED");
        return value;
    }

    private static void require(boolean satisfied, String code) {
        if (!satisfied) throw new AssertionFailure(code);
    }

    private static final class AssertionFailure extends IllegalStateException {
        AssertionFailure(String code) { super(code); }
    }
}
