package io.github.rivomesh.cdc;

import java.io.*;
import java.net.*;
import java.nio.channels.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.*;

/** Single bounded request to a host-configured local reader. Never log the request or relay raw errors. */
public final class NativeReaderSocket {
    private NativeReaderSocket() {}

    public static String request(Path socket, List<String> fields, int maxBytes, int timeoutSeconds)
            throws InterruptedException, IOException, TimeoutException {
        if (!socket.isAbsolute() || maxBytes<1 || timeoutSeconds<1) throw new IllegalArgumentException();
        var request=(Codec.encode(fields)+"\n").getBytes(StandardCharsets.UTF_8);
        if(request.length>32768) throw new IOException("NATIVE_REQUEST_LIMIT");
        try (var executor=Executors.newVirtualThreadPerTaskExecutor();
             var channel=SocketChannel.open(StandardProtocolFamily.UNIX)) {
            var result=executor.submit(()->{
                channel.connect(UnixDomainSocketAddress.of(socket));
                Channels.newOutputStream(channel).write(request);
                channel.shutdownOutput();
                var bytes=Channels.newInputStream(channel).readNBytes(maxBytes+1);
                if(bytes.length==0 || bytes.length>maxBytes || bytes[bytes.length-1]!='\n')
                    throw new IOException("NATIVE_RESPONSE_INVALID");
                return new String(bytes,StandardCharsets.UTF_8);
            });
            try { return result.get(timeoutSeconds,TimeUnit.SECONDS); }
            catch(ExecutionException e) { throw new IOException("NATIVE_READER_UNAVAILABLE"); }
        }
    }
}
