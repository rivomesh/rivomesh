package io.github.rivomesh.cdc;

import org.eclipse.paho.mqttv5.common.MqttException;
import org.junit.jupiter.api.Test;

import javax.net.ssl.SSLHandshakeException;
import javax.net.ssl.SSLPeerUnverifiedException;
import java.io.EOFException;
import java.security.cert.CertificateException;

import static org.junit.jupiter.api.Assertions.*;

class EmqxMessagePublisherTest {
    @Test void temporaryTlsDisconnectRetriesButRejectedBrokerIdentityStops() {
        var earlyDisconnect = new SSLHandshakeException("Remote host terminated the handshake");
        earlyDisconnect.initCause(new EOFException());
        var interrupted = EmqxMessagePublisher.translated(new MqttException(earlyDisconnect), true);
        assertTrue(interrupted.retryable);
        assertEquals("EMQX_CONNECTION_OR_CONFIRM_UNAVAILABLE", interrupted.code);

        var badCertificate = new SSLHandshakeException("Certificate rejected");
        badCertificate.initCause(new CertificateException());
        var untrusted = EmqxMessagePublisher.translated(new MqttException(badCertificate), true);
        assertFalse(untrusted.retryable);
        assertEquals("BROKER_TLS_REJECTED", untrusted.code);

        var wrongIdentity = EmqxMessagePublisher.translated(
                new MqttException(new SSLPeerUnverifiedException("No matching peer name")), true);
        assertFalse(wrongIdentity.retryable);
        assertEquals("BROKER_TLS_REJECTED", wrongIdentity.code);
    }
}
