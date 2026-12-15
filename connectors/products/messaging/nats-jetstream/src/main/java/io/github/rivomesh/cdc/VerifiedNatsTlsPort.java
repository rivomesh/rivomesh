package io.github.rivomesh.cdc;

import io.nats.client.impl.SocketDataPort;

import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import java.io.IOException;

/** Connects JetStream TLS with the connection trust store and verifies the configured entrance name. */
public final class VerifiedNatsTlsPort extends SocketDataPort {
    // The client reports a generic IOException when all servers failed. Keep the
    // handshake result on this connection's options, even on the dial thread.
    static final class Diagnostics extends io.nats.client.impl.ErrorListenerLoggerImpl {
        volatile javax.net.ssl.SSLHandshakeException rejection;
    }

    @Override
    public void upgradeToSecure() throws IOException {
        var options = ((io.nats.client.Connection) connection).getOptions();
        var secured = (SSLSocket) options.getSslContext().getSocketFactory()
                .createSocket(socket, host, port, true);
        try {
            SSLParameters parameters = secured.getSSLParameters();
            parameters.setEndpointIdentificationAlgorithm("HTTPS");
            secured.setUseClientMode(true);
            secured.setSSLParameters(parameters);
            secured.startHandshake();
            in = secured.getInputStream();
            out = secured.getOutputStream();
            socket = secured;
            isSecure = true;
        } catch (IOException | RuntimeException error) {
            if (error instanceof javax.net.ssl.SSLHandshakeException rejected
                    && options.getErrorListener() instanceof Diagnostics diagnostics)
                diagnostics.rejection = rejected;
            try {
                secured.close();
            } catch (IOException closeError) {
                error.addSuppressed(closeError);
            }
            throw error;
        }
    }
}
