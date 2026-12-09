package io.github.rivomesh.cdc;

import java.io.IOException;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;

/** Collects an HTTP response up to the caller's byte limit. */
public final class BoundedHttpBody implements HttpResponse.BodySubscriber<byte[]> {
    private final HttpResponse.BodySubscriber<byte[]> delegate=HttpResponse.BodySubscribers.ofByteArray();
    private Flow.Subscription subscription;
    private int remaining;
    private final String limitError;

    public BoundedHttpBody(int maxBytes, String limitError) {
        this.remaining = maxBytes;
        this.limitError = limitError;
    }

    public CompletionStage<byte[]> getBody(){return delegate.getBody();}
    public void onSubscribe(Flow.Subscription source){subscription=source;delegate.onSubscribe(source);}
    public void onNext(List<ByteBuffer> buffers){
        for(ByteBuffer buffer:buffers){
            remaining-=buffer.remaining();
            if(remaining<0){
                subscription.cancel();
                delegate.onError(new IOException(limitError));
                return;
            }
        }
        delegate.onNext(buffers);
    }
    public void onError(Throwable failure){delegate.onError(failure);}
    public void onComplete(){delegate.onComplete();}
}
