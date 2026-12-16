/*
 * Copyright © 2022-2026 Apple Inc. and the ServiceTalk project authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.servicetalk.http.api;

import io.servicetalk.buffer.api.Buffer;
import io.servicetalk.concurrent.api.Publisher;
import io.servicetalk.concurrent.api.Single;
import io.servicetalk.concurrent.api.TestPublisher;
import io.servicetalk.concurrent.test.internal.TestPublisherSubscriber;
import io.servicetalk.encoding.api.BufferDecoderGroupBuilder;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;

import static io.servicetalk.buffer.netty.BufferAllocators.DEFAULT_ALLOCATOR;
import static io.servicetalk.concurrent.api.Publisher.from;
import static io.servicetalk.concurrent.api.Single.failed;
import static io.servicetalk.concurrent.api.SourceAdapters.toSource;
import static io.servicetalk.encoding.api.Identity.identityEncoder;
import static io.servicetalk.encoding.netty.NettyBufferEncoders.gzipDefault;
import static io.servicetalk.http.api.HttpHeaderNames.CONTENT_ENCODING;
import static io.servicetalk.http.api.HttpHeaderNames.CONTENT_LENGTH;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;

class ContentEncodingHttpRequesterFilterTest extends AbstractHttpRequesterFilterTest {
    @ParameterizedTest(name = "{displayName} [{index}] {0}-{1}")
    @MethodSource("requesterTypes")
    void contentLengthRemovedOnEncode(final RequesterType type, final SecurityType security) throws Exception {
        setUp(security);
        StreamingHttpRequester filter = createFilter(type, (respFactory, request) -> {
            try {
                assertContentLength(request.headers(), request.payloadBody());
            } catch (Exception e) {
                return failed(e);
            }

            // Simulate the server compressed reply, with CONTENT_LENGTH included.
            String responseStr = "aaaaaaaaaaaaaaaa";
            Buffer responseBuf = DEFAULT_ALLOCATOR.fromAscii(responseStr);
            Buffer encoded = gzipDefault().encoder().serialize(responseBuf, DEFAULT_ALLOCATOR);
            return Single.succeeded(respFactory.ok().payloadBody(from(encoded))
                    .addHeader(CONTENT_LENGTH, String.valueOf(encoded.readableBytes()))
                    .addHeader(CONTENT_ENCODING, gzipDefault().encodingName()));
        }, new ContentEncodingHttpRequesterFilter(new BufferDecoderGroupBuilder()
                .add(gzipDefault(), true)
                .add(identityEncoder(), false)
                .build()));

        // Simulate the user (or earlier filter) setting the content length before compression.
        StreamingHttpRequest request = filter.post("/foo");
        String payloadBody = "bbbbbbbbbbbbbbbbbbb";
        request.payloadBody(from(filter.executionContext().bufferAllocator().fromAscii(payloadBody)));
        request.headers().add(CONTENT_LENGTH, String.valueOf(payloadBody.length()));
        request.contentEncoding(gzipDefault());
        StreamingHttpResponse response = filter.request(request).toFuture().get();
        assertContentLength(response.headers(), response.payloadBody());
    }

    @ParameterizedTest(name = "{displayName} [{index}] {0}-{1}")
    @MethodSource("requesterTypes")
    void requestFooterPrecedesLateTrailers(RequesterType type, SecurityType security) throws Exception {
        setUp(security);
        TestPublisherSubscriber<Object> subscriber = new TestPublisherSubscriber<>();
        StreamingHttpRequester filter = createFilter(type, (factory, request) -> {
            toSource(request.messageBody()).subscribe(subscriber);
            return Single.succeeded(factory.ok());
        }, new ContentEncodingHttpRequesterFilter(new BufferDecoderGroupBuilder().add(gzipDefault()).build()));
        TestPublisher<Buffer> source = new TestPublisher<>();
        StreamingHttpRequest request = filter.post("/").contentEncoding(gzipDefault()).payloadBody(source)
                .transform(new StatelessTrailersTransformer<Buffer>() {
                    @Override
                    protected HttpHeaders payloadComplete(HttpHeaders trailers) {
                        return trailers.add("result", "ok");
                    }
                });
        filter.request(request).toFuture().get();
        subscriber.awaitSubscription().request(3);
        source.onNext(DEFAULT_ALLOCATOR.fromAscii("abc"));
        Buffer compressed = DEFAULT_ALLOCATOR.newBuffer().writeBytes((Buffer) subscriber.takeOnNext());
        source.onComplete();
        compressed.writeBytes((Buffer) subscriber.takeOnNext());
        assertThat(((HttpHeaders) subscriber.takeOnNext()).get("result").toString(), equalTo("ok"));
        subscriber.awaitOnComplete();
        assertThat(gzipDefault().decoder().deserialize(compressed, DEFAULT_ALLOCATOR).toString(US_ASCII),
                equalTo("abc"));
    }

    @ParameterizedTest(name = "{displayName} [{index}] {0}-{1}")
    @MethodSource("requesterTypes")
    void requestFooterPrecedesLateTrailersThroughWrapper(RequesterType type, SecurityType security) throws Exception {
        setUp(security);
        TestPublisherSubscriber<Object> subscriber = new TestPublisherSubscriber<>();
        StreamingHttpRequester filter = createFilter(type, (factory, request) -> {
            toSource(request.messageBody()).subscribe(subscriber);
            return Single.succeeded(factory.ok());
        }, new ContentEncodingHttpRequesterFilter(new BufferDecoderGroupBuilder().add(gzipDefault()).build()));
        TestPublisher<Buffer> source = new TestPublisher<>();
        StreamingHttpRequest request = filter.post("/").contentEncoding(gzipDefault()).payloadBody(source)
                .transform(new StatelessTrailersTransformer<Buffer>() {
                    @Override
                    protected HttpHeaders payloadComplete(HttpHeaders trailers) {
                        return trailers.add("result", "ok");
                    }
                });
        filter.request(wrapTransformers(request)).toFuture().get();
        subscriber.awaitSubscription().request(3);
        source.onNext(DEFAULT_ALLOCATOR.fromAscii("abc"));
        Buffer compressed = DEFAULT_ALLOCATOR.newBuffer().writeBytes((Buffer) subscriber.takeOnNext());
        source.onComplete();
        compressed.writeBytes((Buffer) subscriber.takeOnNext());
        assertThat(((HttpHeaders) subscriber.takeOnNext()).get("result").toString(), equalTo("ok"));
        subscriber.awaitOnComplete();
        assertThat(gzipDefault().decoder().deserialize(compressed, DEFAULT_ALLOCATOR).toString(US_ASCII),
                equalTo("abc"));
    }

    @ParameterizedTest(name = "{displayName} [{index}] {0}-{1}")
    @MethodSource("requesterTypes")
    void emptyRequestBodyEncodedThroughWrapper(RequesterType type, SecurityType security) throws Exception {
        setUp(security);
        TestPublisherSubscriber<Object> subscriber = new TestPublisherSubscriber<>();
        StreamingHttpRequester filter = createFilter(type, (factory, request) -> {
            toSource(request.messageBody()).subscribe(subscriber);
            return Single.succeeded(factory.ok());
        }, new ContentEncodingHttpRequesterFilter(new BufferDecoderGroupBuilder().add(gzipDefault()).build()));
        StreamingHttpRequest request = filter.post("/").contentEncoding(gzipDefault());
        filter.request(wrapTransformers(request)).toFuture().get();
        subscriber.awaitSubscription().request(1);
        Buffer compressed = (Buffer) subscriber.takeOnNext();
        subscriber.awaitOnComplete();
        assertThat(gzipDefault().decoder().deserialize(compressed, DEFAULT_ALLOCATOR).readableBytes(), equalTo(0));
    }

    @ParameterizedTest(name = "{displayName} [{index}] {0}-{1}")
    @MethodSource("requesterTypes")
    void emptyRequestBodyEncodedWithoutWrapper(RequesterType type, SecurityType security) throws Exception {
        setUp(security);
        TestPublisherSubscriber<Object> subscriber = new TestPublisherSubscriber<>();
        StreamingHttpRequester filter = createFilter(type, (factory, request) -> {
            toSource(request.messageBody()).subscribe(subscriber);
            return Single.succeeded(factory.ok());
        }, new ContentEncodingHttpRequesterFilter(new BufferDecoderGroupBuilder().add(gzipDefault()).build()));
        StreamingHttpRequest request = filter.post("/").contentEncoding(gzipDefault());
        filter.request(request).toFuture().get();
        assertThat(((PayloadInfo) request).isEmpty(), equalTo(false));
        subscriber.awaitSubscription().request(1);
        Buffer compressed = (Buffer) subscriber.takeOnNext();
        subscriber.awaitOnComplete();
        assertThat(gzipDefault().decoder().deserialize(compressed, DEFAULT_ALLOCATOR).readableBytes(), equalTo(0));
    }

    @Test
    void requestEncodingRespectsMessageBodyContract() throws Exception {
        requestThroughShapePreservingAdapter(true);
    }

    @Test
    void identityRequestRespectsMessageBodyContract() throws Exception {
        requestThroughShapePreservingAdapter(false);
    }

    private void requestThroughShapePreservingAdapter(boolean encode) throws Exception {
        setUp(SecurityType.Insecure);
        StreamingHttpRequester filter = createFilter(RequesterType.Client, (factory, request) -> {
            try {
                Buffer bytes = request.payloadBody().collect(DEFAULT_ALLOCATOR::newBuffer,
                        Buffer::writeBytes).toFuture().get();
                String value = encode ? gzipDefault().decoder().deserialize(bytes, DEFAULT_ALLOCATOR).toString(US_ASCII)
                        : bytes.toString(US_ASCII);
                assertThat(value, equalTo("abc"));
                return Single.succeeded(factory.ok());
            } catch (Exception e) {
                return failed(e);
            }
        }, new ContentEncodingHttpRequesterFilter(new BufferDecoderGroupBuilder().add(gzipDefault()).build()));
        StreamingHttpRequest request = filter.post("/").payloadBody(from(DEFAULT_ALLOCATOR.fromAscii("abc")));
        if (encode) {
            request.contentEncoding(gzipDefault());
        }
        AtomicInteger messageBodyTransformations = new AtomicInteger();
        StreamingHttpRequest adapted = shapePreservingAdapter(request, messageBodyTransformations);
        if (!encode) {
            adapted.transformMessageBody(body -> body.beforeOnNext(item -> { }));
        }
        filter.request(adapted).toFuture().get();
        assertThat(messageBodyTransformations.get(), equalTo(encode ? 0 : 1));
    }

    private static StreamingHttpRequest shapePreservingAdapter(StreamingHttpRequest delegate,
                                                              AtomicInteger transformations) {
        return (StreamingHttpRequest) Proxy.newProxyInstance(StreamingHttpRequest.class.getClassLoader(),
                new Class<?>[]{StreamingHttpRequest.class}, (proxy, method, args) -> {
                    if ("transformMessageBody".equals(method.getName())) {
                        transformations.incrementAndGet();
                        @SuppressWarnings("unchecked")
                        UnaryOperator<Publisher<?>> transform = (UnaryOperator<Publisher<?>>) args[0];
                        args[0] = (UnaryOperator<Publisher<?>>) body -> {
                            AtomicInteger sourceBytes = new AtomicInteger();
                            AtomicInteger resultBytes = new AtomicInteger();
                            Publisher<?> source = body.beforeOnNext(item -> {
                                if (item instanceof Buffer) {
                                    sourceBytes.addAndGet(((Buffer) item).readableBytes());
                                }
                            });
                            return transform.apply(source).beforeOnNext(item -> {
                                if (item instanceof Buffer) {
                                    resultBytes.addAndGet(((Buffer) item).readableBytes());
                                }
                            }).beforeOnComplete(() -> {
                                if (sourceBytes.get() != resultBytes.get()) {
                                    throw new IllegalStateException("message body size changed: " + sourceBytes.get() +
                                            " -> " + resultBytes.get());
                                }
                            });
                        };
                    }
                    try {
                        Object result = method.invoke(delegate, args);
                        return result == delegate ? proxy : result;
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }

    private static StreamingHttpRequest wrapTransformers(StreamingHttpRequest request) {
        return (StreamingHttpRequest) Proxy.newProxyInstance(
                StreamingHttpRequest.class.getClassLoader(), new Class<?>[]{StreamingHttpRequest.class},
                (proxy, method, args) -> {
                    if (("transformPayloadBody".equals(method.getName()) ||
                            "transformMessageBody".equals(method.getName())) && args != null && args.length == 1 &&
                            args[0] instanceof UnaryOperator) {
                        @SuppressWarnings("unchecked")
                        UnaryOperator<Publisher<?>> operator = (UnaryOperator<Publisher<?>>) args[0];
                        args[0] = (UnaryOperator<Publisher<?>>) operator::apply;
                    }
                    try {
                        Object result = method.invoke(request, args);
                        return result == request ? proxy : result;
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }

    static void assertContentLength(HttpHeaders headers, Publisher<Buffer> publisher) throws Exception {
        CharSequence reqLen = headers.get(CONTENT_LENGTH);
        if (reqLen != null) {
            final int len = publisher.collect(() -> 0, (sum, buff) -> sum + buff.readableBytes()).toFuture().get();
            assertThat(Integer.parseInt(reqLen.toString()), equalTo(len));
        }
    }
}
