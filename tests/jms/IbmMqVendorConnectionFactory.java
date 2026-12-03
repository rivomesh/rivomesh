import com.ibm.mq.jms.MQConnectionFactory;
import com.ibm.msg.client.wmq.WMQConstants;

import javax.jms.JMSException;
import java.net.URI;

/** IBM MQI client settings for VendorQueueAcceptance. Compiled separately with the IBM SDK. */
public final class IbmMqVendorConnectionFactory extends MQConnectionFactory {
    public IbmMqVendorConnectionFactory(String endpoint) throws JMSException {
        URI address = URI.create(endpoint);
        boolean tls = "tcps".equals(address.getScheme());
        if ((!tls && !"tcp".equals(address.getScheme())) || address.getHost() == null
                || address.getPort() == 0 || address.getPort() > 65535 || !address.getRawPath().isEmpty()
                || address.getRawQuery() != null || address.getRawUserInfo() != null || address.getRawFragment() != null)
            throw new IllegalArgumentException("IBM_MQ_TEST_ENDPOINT_INVALID");
        setHostName(address.getHost());
        setPort(address.getPort() < 0 ? 1414 : address.getPort());
        setTransportType(WMQConstants.WMQ_CM_CLIENT);
        setQueueManager(required("RIVOMESH_JMS_IBM_QUEUE_MANAGER"));
        setChannel(required("RIVOMESH_JMS_IBM_CHANNEL"));
        setBooleanProperty(WMQConstants.USER_AUTHENTICATION_MQCSP, true);
        if (tls) {
            setSSLCipherSuite(required("RIVOMESH_JMS_IBM_CIPHER_SUITE"));
            setSSLPeerName(required("RIVOMESH_JMS_IBM_PEER_NAME"));
        }
    }

    private static String required(String key) {
        String value = System.getenv(key);
        if (value == null || value.isBlank()) throw new IllegalArgumentException(key);
        return value;
    }
}
