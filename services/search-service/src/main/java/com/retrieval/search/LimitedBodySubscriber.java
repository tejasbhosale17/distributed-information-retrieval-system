package com.retrieval.search;

import java.io.IOException;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;

final class LimitedBodySubscriber implements HttpResponse.BodySubscriber<byte[]> {
    private final HttpResponse.BodySubscriber<byte[]> delegate = HttpResponse.BodySubscribers.ofByteArray();
    private final long limit;
    private Flow.Subscription subscription;
    private long bytes;

    LimitedBodySubscriber(long limit) {
        this.limit = limit;
    }

    public CompletionStage<byte[]> getBody() { return delegate.getBody(); }

    public void onSubscribe(Flow.Subscription value) {
        subscription = value;
        delegate.onSubscribe(value);
    }

    public void onNext(List<ByteBuffer> buffers) {
        for (ByteBuffer buffer : buffers) {
            if (buffer.remaining() > limit - bytes) {
                subscription.cancel();
                delegate.onError(new IOException("Response too large"));
                return;
            }
            bytes += buffer.remaining();
        }
        delegate.onNext(buffers);
    }

    public void onError(Throwable error) { delegate.onError(error); }
    public void onComplete() { delegate.onComplete(); }
}
