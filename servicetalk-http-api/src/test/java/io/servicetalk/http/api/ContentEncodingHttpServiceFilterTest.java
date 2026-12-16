/*
 * Copyright © 2021-2026 Apple Inc. and the ServiceTalk project authors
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
import io.servicetalk.buffer.api.CharSequences;
import io.servicetalk.concurrent.api.Publisher;
import io.servicetalk.concurrent.api.Single;
import io.servicetalk.concurrent.api.TestPublisher;
import io.servicetalk.concurrent.test.internal.TestPublisherSubscriber;
import io.servicetalk.encoding.api.BufferDecoderGroupBuilder;
import io.servicetalk.encoding.api.BufferEncoder;
import io.servicetalk.encoding.api.BufferEncoderDecoder;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.UnaryOperator;

import static io.servicetalk.buffer.api.CharSequences.contentEqualsIgnoreCase;
import static io.servicetalk.buffer.api.ReadOnlyBufferAllocators.DEFAULT_RO_ALLOCATOR;
import static io.servicetalk.buffer.netty.BufferAllocators.DEFAULT_ALLOCATOR;
import static io.servicetalk.concurrent.api.Publisher.defer;
import static io.servicetalk.concurrent.api.Publisher.from;
import static io.servicetalk.concurrent.api.Single.failed;
import static io.servicetalk.concurrent.api.SourceAdapters.toSource;
import static io.servicetalk.concurrent.internal.DeliberateException.DELIBERATE_EXCEPTION;
import static io.servicetalk.encoding.api.Identity.identityEncoder;
import static io.servicetalk.encoding.netty.NettyBufferEncoders.deflateDefault;
import static io.servicetalk.encoding.netty.NettyBufferEncoders.gzipDefault;
import static io.servicetalk.http.api.ContentEncodingHttpRequesterFilterTest.assertContentLength;
import static io.servicetalk.http.api.ContentEncodingHttpServiceFilter.matchAndRemoveEncoding;
import static io.servicetalk.http.api.HttpHeaderNames.ACCEPT_ENCODING;
import static io.servicetalk.http.api.HttpHeaderNames.CONTENT_ENCODING;
import static io.servicetalk.http.api.HttpHeaderNames.CONTENT_LENGTH;
import static io.servicetalk.http.api.HttpHeaderNames.CONTENT_RANGE;
import static io.servicetalk.http.api.HttpHeaderNames.ETAG;
import static io.servicetalk.http.api.HttpHeaderNames.TRAILER;
import static io.servicetalk.http.api.HttpHeaderNames.VARY;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static java.util.Arrays.asList;
import static java.util.Collections.emptyList;
import static java.util.Collections.singletonList;
import static java.util.function.Function.identity;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class ContentEncodingHttpServiceFilterTest extends AbstractHttpServiceFilterTest {
    @ParameterizedTest(name = "{displayName} [{index}] {0}")
    @CsvSource({
            "gzip;q=0, identity",
            "'deflate;q=0.5, x-gzip;q=0, *;q=1', identity",
            "'deflate;q=0.5, X-GZip ;q=1', x-gzip",
            "'x-gzip, gzip;q=0, *', deflate",
            "'x-gzip-other, deflate', deflate",
            "'x-x-gzip', identity",
            "'x-gzip-other, *', gzip",
            "'x-gzip, gzip', gzip",
            "'gzip other, deflate', deflate",
            "'gzip other, *;q=1', gzip",
            "'gzip ;q=0.1, identity;q=0.2', identity",
            "'gzip;q=0.4, *;q=0.4', gzip",
            "'*;q=0.1, gzip;q=0.2, gzip;q=0.4, deflate;q=0.3', gzip",
            "'gzip, gzip;q=0, deflate', deflate",
            "'gzip;q=1, deflate;q=0.5, GZIP;q=0', deflate",
            "'deflate;q=1, gzip;q=1', deflate",
            "'*;q=1, deflate;q=1', deflate",
            "'gzip;q=0, gzip, *', deflate",
            "'*;q=0, *', identity",
            "'*, *;q=0', identity",
            "'gzip;q=0.3, *;q=0.9, *;q=0.1', deflate",
            "'gzip;q=0.2, deflate;q=0.5, gzip;q=0.5', deflate",
            "'gzip;q=invalid, *', deflate",
            "'gzip;q=0, *', deflate",
            "'*, gzip;q=0.000', deflate",
            "'*;q=0, gzip', gzip",
            "'gzip;q=0.2, deflate;q=0.95', deflate",
            "'deflate;q=0.2, gzip;q=0.2', deflate",
            "'gzip;q=0.002, deflate;q=0.01', deflate",
            "'gzip;q=0.2, identity;q=1', identity",
            "'gzip-extra, deflate', deflate",
            "'*extra', identity",
            "'gZiP ; Q=0.000', identity",
            "'deflate, gzip', deflate",
            "'gzip, deflate', gzip",
            "'br,, DEFLATE', deflate",
            "'gzip;q=0.1, *;q=0.9', deflate",
            "'gzip;q=0.9, *;q=0.1', gzip",
            "'gzip;q=0.0, deflate;q=0., *', identity",
            "'gzip\t;\tq=0.1, deflate;q=0.2', deflate",
            "'gzip;q=1.001, deflate', deflate",
            "'gzip;q=0.1111, deflate', deflate",
            "'gzip;q=0.5x', identity",
            "'gzip;unknown', identity",
            "'gzip;q=', identity",
            "'', identity",
            "'gzip;q=1.000', gzip",
            "'gzip;q=invalid', identity"
    })
    void negotiateResponseEncoding(String accept, String expected) throws Exception {
        StreamingHttpRequester requester = createFilter((factory, request) -> Single.succeeded(
                factory.ok().payloadBody(from(DEFAULT_ALLOCATOR.fromAscii("payload")))),
                new ContentEncodingHttpServiceFilter(asList(gzipDefault(), deflateDefault(), identityEncoder())));
        StreamingHttpResponse response = requester.request(requester.get("/").addHeader(ACCEPT_ENCODING, accept))
                .toFuture().get();
        assertThat(response.headers().get(CONTENT_ENCODING, "identity").toString(), is(expected));
        response.payloadBody().ignoreElements().toFuture().get();
    }

    @ParameterizedTest(name = "{displayName} [{index}] {0}, {1}")
    @CsvSource({"identity, gzip;q=0.1", "gzip;q=0.1, identity", "gzip, gzip;q=0", "gzip;q=0, gzip",
            "gzip, X-GZIP;q=0", "x-gzip, gzip;q=0"})
    void repeatedFieldsRespectIdentityAndExclusions(String first, String second) throws Exception {
        StreamingHttpRequester requester = createFilter((factory, request) -> Single.succeeded(factory.ok()
                        .addHeader(VARY, "Origin")),
                new ContentEncodingHttpServiceFilter(singletonList(gzipDefault())));
        StreamingHttpResponse response = requester.request(requester.get("/").addHeader(ACCEPT_ENCODING, first)
                .addHeader(ACCEPT_ENCODING, second)).toFuture().get();
        assertNull(response.headers().get(CONTENT_ENCODING));
        assertThat(response.headers().contains(VARY, "Origin"), is(true));
        assertThat(response.headers().contains(VARY, ACCEPT_ENCODING), is(true));
    }

    @ParameterizedTest(name = "{displayName} [{index}] head={0}, offerGzip={1}")
    @CsvSource({"true, false", "true, true", "false, false", "false, true"})
    void immutableEmptyHeadersDoNotRequireVary(boolean head, boolean offerGzip) throws Exception {
        HttpResponseStatus status = head ? HttpResponseStatus.OK : HttpResponseStatus.NOT_MODIFIED;
        StreamingHttpRequester requester = createFilter((factory, request) -> Single.succeeded(
                StreamingHttpResponses.newResponse(status, HttpProtocolVersion.HTTP_1_1, EmptyHttpHeaders.INSTANCE,
                        DEFAULT_ALLOCATOR, DefaultHttpHeadersFactory.INSTANCE)),
                new ContentEncodingHttpServiceFilter(singletonList(gzipDefault())));
        StreamingHttpRequest request = head ? requester.head("/") : requester.get("/");
        if (offerGzip) {
            request.addHeader(ACCEPT_ENCODING, "gzip");
        }
        StreamingHttpResponse response = requester.request(request).toFuture().get();
        assertThat(response.status(), is(status));
        assertThat(response.headers().isEmpty(), is(true));
    }

    @ParameterizedTest(name = "{displayName} [{index}] vary={0}")
    @ValueSource(booleans = {false, true})
    void readOnlyHeadersPreventBodyTransformation(boolean vary) throws Exception {
        HttpHeaders fields = DefaultHttpHeadersFactory.INSTANCE.newHeaders().add(CONTENT_LENGTH, "3");
        HttpHeaders readOnly = mock(HttpHeaders.class, delegatesTo(fields));
        if (vary) {
            fields.add(VARY, ACCEPT_ENCODING);
            doThrow(UnsupportedOperationException.class).when(readOnly).remove(CONTENT_LENGTH);
        } else {
            doThrow(UnsupportedOperationException.class).when(readOnly).add(VARY, ACCEPT_ENCODING);
        }
        StreamingHttpRequester requester = createFilter((factory, request) -> Single.succeeded(
                StreamingHttpResponses.newResponse(HttpResponseStatus.OK, HttpProtocolVersion.HTTP_1_1,
                        readOnly, DEFAULT_ALLOCATOR, DefaultHttpHeadersFactory.INSTANCE)
                        .payloadBody(from(DEFAULT_ALLOCATOR.fromAscii("abc")))),
                new ContentEncodingHttpServiceFilter(singletonList(gzipDefault())));
        StreamingHttpResponse response = requester.request(requester.get("/").addHeader(ACCEPT_ENCODING, "gzip"))
                .toFuture().get();
        assertThat(response.headers().get(CONTENT_LENGTH), is("3"));
        assertNull(response.headers().get(CONTENT_ENCODING));
        assertThat(response.toResponse().toFuture().get().payloadBody().toString(US_ASCII), is("abc"));
    }

    @ParameterizedTest(name = "{displayName} [{index}] {0}")
    @CsvSource({"'*'", "'Origin, Accept-Encoding'"})
    void preservesExistingVary(String vary) throws Exception {
        StreamingHttpRequester requester = createFilter((factory, request) -> Single.succeeded(factory.ok()
                        .addHeader(VARY, vary)),
                new ContentEncodingHttpServiceFilter(singletonList(gzipDefault())));
        StreamingHttpResponse response = requester.request(requester.get("/").addHeader(ACCEPT_ENCODING, "gzip"))
                .toFuture().get();
        Iterator<? extends CharSequence> values = response.headers().valuesIterator(VARY);
        assertThat(values.next().toString(), is(vary));
        assertThat(values.hasNext(), is(false));
        response.payloadBody().ignoreElements().toFuture().get();
    }

    @ParameterizedTest(name = "{displayName} [{index}] identityOnly={0}")
    @ValueSource(booleans = {false, true})
    void noCompressionLeavesVaryUnchanged(boolean identityOnly) throws Exception {
        StreamingHttpRequester requester = createFilter((factory, request) -> Single.succeeded(factory.ok()),
                new ContentEncodingHttpServiceFilter(identityOnly ? singletonList(identityEncoder()) : emptyList()));
        StreamingHttpResponse response = requester.request(requester.get("/").addHeader(ACCEPT_ENCODING, "gzip"))
                .toFuture().get();
        assertNull(response.headers().get(VARY));
    }

    @Test
    void registeredGzipAliasesSharePreferences() {
        assertThat(AcceptEncoding.negotiate("deflate;q=0.5, x-gzip;q=0, *;q=1",
                asList(gzipDefault(), deflateDefault())), is(deflateDefault()));
        BufferEncoder alias = mock(BufferEncoder.class);
        when(alias.encodingName()).thenReturn("X-Gzip");
        assertThat(AcceptEncoding.negotiate("gzip", asList(alias, gzipDefault())), is(alias));
        assertThat(AcceptEncoding.negotiate("x-gzip", asList(gzipDefault(), alias)), is(gzipDefault()));
        assertNull(AcceptEncoding.negotiate("gzip;q=1, x-gzip;q=0, *", asList(gzipDefault(), alias)));
        assertNull(AcceptEncoding.negotiate("gzip;q=0, *", singletonList(alias)));
    }

    @ParameterizedTest(name = "{displayName} [{index}] {0}")
    @CsvSource({"'br, GZIP ;q=1', gzip", "'*', X-Gzip", "'gzip, x-gzip', X-Gzip"})
    void registeredAliasUsesAdvertisedName(String accept, String expected) throws Exception {
        BufferEncoder alias = mock(BufferEncoder.class);
        when(alias.encodingName()).thenReturn("X-Gzip");
        when(alias.streamingEncoder()).thenReturn(gzipDefault().streamingEncoder());
        StreamingHttpRequester requester = createFilter((factory, request) -> Single.succeeded(factory.ok()
                .payloadBody(from(DEFAULT_ALLOCATOR.fromAscii("abc")))),
                new ContentEncodingHttpServiceFilter(singletonList(alias)));
        HttpResponse response = requester.request(requester.get("/").addHeader(ACCEPT_ENCODING, accept))
                .flatMap(StreamingHttpResponse::toResponse).toFuture().get();
        assertThat(response.headers().get(CONTENT_ENCODING).toString(), is(expected));
        assertThat(gzipDefault().decoder().deserialize(response.payloadBody(), DEFAULT_ALLOCATOR).toString(US_ASCII),
                is("abc"));
    }

    @ParameterizedTest(name = "{displayName} [{index}] {0}, {1}")
    @CsvSource({"deflate, gzip", "deflate, x-gzip", "gzip, gzip"})
    void alreadyEncodedResponseIsNotCompressedAgain(String original, String coding) throws Exception {
        BufferEncoderDecoder encoder = "gzip".equals(original) ? gzipDefault() : deflateDefault();
        StreamingHttpRequester requester = createFilter((factory, request) -> {
            Buffer encoded = encoder.encoder().serialize(DEFAULT_ALLOCATOR.fromAscii("abc"), DEFAULT_ALLOCATOR);
            return Single.succeeded(factory.ok().addHeader(CONTENT_ENCODING, original)
                    .addHeader(CONTENT_LENGTH, Integer.toString(encoded.readableBytes())).payloadBody(from(encoded)));
        }, new ContentEncodingHttpServiceFilter(singletonList(gzipDefault())));
        HttpResponse response = requester.request(requester.get("/").addHeader(ACCEPT_ENCODING, original)
                .addHeader(ACCEPT_ENCODING, coding)).flatMap(StreamingHttpResponse::toResponse).toFuture().get();
        Iterator<? extends CharSequence> values = response.headers().valuesIterator(CONTENT_ENCODING);
        assertThat(values.next().toString(), is(original));
        assertThat(values.hasNext(), is(false));
        assertThat(response.headers().get(CONTENT_LENGTH).toString(),
                is(Integer.toString(response.payloadBody().readableBytes())));
        assertThat(encoder.decoder().deserialize(response.payloadBody(), DEFAULT_ALLOCATOR).toString(US_ASCII),
                is("abc"));
    }

    @ParameterizedTest(name = "{displayName} [{index}] {0}")
    @ValueSource(strings = {"Content-Digest", "Repr-Digest"})
    void digestOnlyOnGetKeepsValidatorsConsistent(String name) throws Exception {
        StreamingHttpRequester requester = createFilter((factory, request) -> {
            StreamingHttpResponse response;
            if (request.headers().contains(HttpHeaderNames.IF_NONE_MATCH)) {
                response = factory.notModified();
            } else if (HttpRequestMethod.HEAD.equals(request.method())) {
                response = factory.ok();
            } else {
                response = factory.ok().addHeader(name, "sha-256=:ungWv48Bz+pBQUDeXa4iI7ADYaOWF3qctBD/YfIAFa0=:")
                        .payloadBody(from(DEFAULT_ALLOCATOR.fromAscii("abc")));
            }
            return Single.succeeded(response.addHeader(ETAG, "\"v1\""));
        }, new ContentEncodingHttpServiceFilter(singletonList(gzipDefault())));
        HttpResponse get = requester.request(requester.get("/").addHeader(ACCEPT_ENCODING, "gzip"))
                .flatMap(StreamingHttpResponse::toResponse).toFuture().get();
        assertNull(get.headers().get(CONTENT_ENCODING));
        String tag = get.headers().get(ETAG).toString();
        StreamingHttpResponse revalidated = requester.request(requester.get("/").addHeader(ACCEPT_ENCODING, "gzip")
                .addHeader(HttpHeaderNames.IF_NONE_MATCH, tag)).toFuture().get();
        StreamingHttpResponse head = requester.request(requester.head("/").addHeader(ACCEPT_ENCODING, "gzip"))
                .toFuture().get();
        assertThat(revalidated.status(), is(HttpResponseStatus.NOT_MODIFIED));
        assertThat(revalidated.headers().get(ETAG).toString(), is(tag));
        assertThat(head.headers().get(ETAG).toString(), is(tag));
    }

    @ParameterizedTest(name = "{displayName} [{index}] {0}")
    @ValueSource(strings = {"Content-Digest", "Repr-Digest"})
    void digestPreservesRepresentation(String name) throws Exception {
        String digest = "sha-256=:ungWv48Bz+pBQUDeXa4iI7ADYaOWF3qctBD/YfIAFa0=:";
        StreamingHttpRequester requester = createFilter((factory, request) -> Single.succeeded(factory.ok()
                .addHeader(name, digest).addHeader(CONTENT_LENGTH, "3").addHeader(ETAG, "W/\"v1\"")
                .payloadBody(from(DEFAULT_ALLOCATOR.fromAscii("abc")))),
                new ContentEncodingHttpServiceFilter(singletonList(gzipDefault())));
        HttpResponse response = requester.request(requester.get("/").addHeader(ACCEPT_ENCODING, "identity;q=0.1, gzip"))
                .flatMap(StreamingHttpResponse::toResponse).toFuture().get();
        assertNull(response.headers().get(CONTENT_ENCODING));
        assertThat(response.headers().get(VARY), is(ACCEPT_ENCODING));
        assertThat(response.headers().get(name), is(digest));
        assertThat(response.headers().get(CONTENT_LENGTH), is("3"));
        assertThat(response.headers().get(ETAG), is("W/\"v1\""));
        assertThat(response.payloadBody().toString(US_ASCII), is("abc"));
    }

    @ParameterizedTest(name = "{displayName} [{index}] {0}")
    @CsvSource({"'other, CoNtEnT-Digest, more', true", "'Repr-Digest ', true", "Content-Digest-Other, false"})
    void digestTrailersReflectCompression(String declaration, boolean preserve) throws Exception {
        StreamingHttpRequester requester = createFilter((factory, request) -> Single.succeeded(factory.ok()
                .addHeader(TRAILER, "result").addHeader(TRAILER, declaration)
                .payloadBody(from(DEFAULT_ALLOCATOR.fromAscii("abc")))
                .transform(new StatelessTrailersTransformer<Buffer>() {
                    @Override
                    protected HttpHeaders payloadComplete(HttpHeaders trailers) {
                        return trailers.add("result", "ok").add("content-digest", "a").add("repr-digest", "b");
                    }
                })), new ContentEncodingHttpServiceFilter(singletonList(gzipDefault())));
        HttpResponse response = requester.request(requester.get("/").addHeader(ACCEPT_ENCODING, "br")
                .addHeader(ACCEPT_ENCODING, "gzip")).flatMap(StreamingHttpResponse::toResponse).toFuture().get();
        assertThat(response.headers().contains(CONTENT_ENCODING), is(!preserve));
        assertThat(response.trailers().get("result"), is("ok"));
        assertThat(response.trailers().get("content-digest"), is(preserve ? "a" : null));
        assertThat(response.trailers().get("repr-digest"), is(preserve ? "b" : null));
        if (preserve) {
            assertThat(response.payloadBody().toString(US_ASCII), is("abc"));
        }
    }

    @ParameterizedTest(name = "{displayName} [{index}] trailers={0}")
    @ValueSource(booleans = {false, true})
    void delegatingResponseWrapperPreservesCompression(boolean trailers) throws Exception {
        StreamingHttpRequester requester = createFilter((factory, request) -> {
            StreamingHttpResponse response = factory.ok().payloadBody(from(DEFAULT_ALLOCATOR.fromAscii("abc")));
            if (trailers) {
                response.transform(new StatelessTrailersTransformer<Buffer>() {
                    @Override
                    protected HttpHeaders payloadComplete(HttpHeaders trailers) {
                        return trailers.add("content-digest", "value").add("result", "ok").add(ETAG, "\"v1\"");
                    }
                });
            } else {
                response.addHeader(CONTENT_LENGTH, "3");
            }
            return Single.succeeded(mock(StreamingHttpResponse.class, delegatesTo(response)));
        }, new ContentEncodingHttpServiceFilter(singletonList(gzipDefault())));
        HttpResponse response = requester.request(requester.get("/").addHeader(ACCEPT_ENCODING, "identity;q=0")
                .addHeader(ACCEPT_ENCODING, "gzip")).flatMap(StreamingHttpResponse::toResponse).toFuture().get();
        assertThat(response.headers().get(CONTENT_ENCODING).toString(), is("gzip"));
        assertThat(response.headers().get(VARY), is(ACCEPT_ENCODING));
        assertNull(response.headers().get(CONTENT_LENGTH));
        assertThat(gzipDefault().decoder().deserialize(response.payloadBody(), DEFAULT_ALLOCATOR).toString(US_ASCII),
                is("abc"));
        if (trailers) {
            assertNull(response.trailers().get("content-digest"));
            assertThat(response.trailers().get("result"), is("ok"));
            assertThat(response.trailers().get(ETAG), is("W/\"v1\""));
        }
    }

    @ParameterizedTest(name = "{displayName} [{index}] trailers={0}, rewrap={1}")
    @CsvSource({"false, false", "true, false", "true, true"})
    void wrapperRefreshesCachedMessageBodyOnTransformation(boolean trailers, boolean rewrap) throws Exception {
        StreamingHttpRequester requester = createFilter((factory, request) -> {
            StreamingHttpResponse response = factory.ok().payloadBody(
                    defer(() -> from(DEFAULT_ALLOCATOR.fromAscii("abc"))));
            if (trailers) {
                response.transform(new StatelessTrailersTransformer<Buffer>() {
                    @Override
                    protected HttpHeaders payloadComplete(HttpHeaders trailers) {
                        return trailers.add("result", "ok");
                    }
                });
            }
            AtomicReference<Publisher<Object>> cached = new AtomicReference<>(response.messageBody());
            return Single.succeeded(mock(StreamingHttpResponse.class, invocation -> {
                String name = invocation.getMethod().getName();
                if ("messageBody".equals(name)) {
                    return cached.get();
                }
                if (rewrap && "transformPayloadBody".equals(name)) {
                    @SuppressWarnings("unchecked")
                    UnaryOperator<Publisher<Buffer>> operator = invocation.getArgument(0);
                    invocation.getArguments()[0] = (UnaryOperator<Publisher<Buffer>>) operator::apply;
                }
                Object result = delegatesTo(response).answer(invocation);
                if (name.startsWith("transform")) {
                    cached.set(response.messageBody());
                }
                return result == response ? invocation.getMock() : result;
            }));
        }, new ContentEncodingHttpServiceFilter(singletonList(gzipDefault())));
        StreamingHttpResponse response = requester.request(requester.get("/").addHeader(ACCEPT_ENCODING, "gzip"))
                .toFuture().get();
        assertThat(response.headers().get(CONTENT_ENCODING).toString(), is("gzip"));
        for (int i = 0; i < 2; ++i) {
            Buffer compressed = DEFAULT_ALLOCATOR.newBuffer();
            boolean sawTrailers = false;
            boolean sawAnyTrailer = false;
            for (Object item : response.messageBody().toFuture().get()) {
                assertThat(sawAnyTrailer, is(false));
                if (item instanceof HttpHeaders) {
                    sawAnyTrailer = true;
                    if (trailers) {
                        assertThat(((HttpHeaders) item).get("result"), is("ok"));
                        sawTrailers = true;
                    } else {
                        throw new AssertionError("unexpected trailers");
                    }
                } else {
                    compressed.writeBytes((Buffer) item);
                }
            }
            assertThat(sawTrailers, is(trailers));
            assertThat(gzipDefault().decoder().deserialize(compressed, DEFAULT_ALLOCATOR).toString(US_ASCII),
                    is("abc"));
        }
    }

    @ParameterizedTest(name = "{displayName} [{index}] {0}")
    @ValueSource(strings = {"body", "headers", "rewrap", "unsupported", "noBodyAccess", "deferred"})
    void nonDelegatingResponseWrapperPreservesRepresentation(String variant) throws Exception {
        List<Runnable> deferred = new ArrayList<>();
        StreamingHttpRequester requester = createFilter((factory, request) -> {
            StreamingHttpResponse response = factory.ok().addHeader(CONTENT_LENGTH, "3")
                    .payloadBody(from(DEFAULT_ALLOCATOR.fromAscii("abc")));
            StreamingHttpResponse wrapper = mock(StreamingHttpResponse.class, delegatesTo(response));
            switch (variant) {
                case "body":
                    doReturn(from(DEFAULT_ALLOCATOR.fromAscii("xyz"))).when(wrapper).messageBody();
                    break;
                case "headers":
                    HttpHeaders exposed = factory.ok().addHeader(CONTENT_LENGTH, "3").headers();
                    doReturn(exposed).when(wrapper).headers();
                    break;
                case "rewrap":
                    doAnswer(invocation -> {
                        UnaryOperator<Publisher<Buffer>> transform = invocation.getArgument(0);
                        response.transformPayloadBody(transform::apply);
                        return wrapper;
                    }).when(wrapper).transformPayloadBody(any());
                    break;
                case "unsupported":
                    doThrow(new UnsupportedOperationException()).when(wrapper).transformPayloadBody(any());
                    break;
                case "noBodyAccess":
                    doThrow(new UnsupportedOperationException()).when(wrapper).messageBody();
                    break;
                case "deferred":
                    doAnswer(invocation -> {
                        UnaryOperator<Publisher<Buffer>> transform = invocation.getArgument(0);
                        deferred.add(() -> {
                            response.transformPayloadBody(transform);
                        });
                        return wrapper;
                    }).when(wrapper).transformPayloadBody(any());
                    break;
                default:
                    throw new AssertionError(variant);
            }
            return Single.succeeded(wrapper);
        }, new ContentEncodingHttpServiceFilter(singletonList(gzipDefault())));
        StreamingHttpResponse response = requester.request(requester.get("/").addHeader(ACCEPT_ENCODING, "gzip"))
                .toFuture().get();
        if ("deferred".equals(variant)) {
            deferred.get(0).run();
        }
        HttpResponse aggregated = response.toResponse().toFuture().get();
        if ("rewrap".equals(variant)) {
            assertThat(response.headers().get(CONTENT_ENCODING), is(gzipDefault().encodingName()));
            assertNull(response.headers().get(CONTENT_LENGTH));
            assertThat(gzipDefault().decoder().deserialize(aggregated.payloadBody(), DEFAULT_ALLOCATOR)
                    .toString(US_ASCII), is("abc"));
        } else {
            assertNull(response.headers().get(CONTENT_ENCODING));
            assertThat(response.headers().get(CONTENT_LENGTH), is("3"));
            assertNull(aggregated.headers().get(CONTENT_ENCODING));
            assertThat(aggregated.payloadBody().toString(US_ASCII), is("abc"));
        }
    }

    @Test
    void rewrappedResponseFooterPrecedesSanitizedTrailers() throws Exception {
        TestPublisher<Buffer> payload = new TestPublisher<>();
        AtomicReference<HttpHeaders> originalTrailers = new AtomicReference<>();
        StreamingHttpRequester requester = createFilter((factory, request) -> {
            StreamingHttpResponse response = factory.ok().payloadBody(payload)
                    .transform(new StatelessTrailersTransformer<Buffer>() {
                        @Override
                        protected HttpHeaders payloadComplete(HttpHeaders trailers) {
                            originalTrailers.set(trailers.add("content-digest", "old")
                                    .add(ETAG, "\"v1\"").add("result", "ok"));
                            return originalTrailers.get();
                        }
                    });
            StreamingHttpResponse wrapper = mock(StreamingHttpResponse.class, delegatesTo(response));
            doAnswer(invocation -> {
                UnaryOperator<Publisher<Buffer>> transform = invocation.getArgument(0);
                response.transformPayloadBody(transform::apply);
                return wrapper;
            }).when(wrapper).transformPayloadBody(any());
            return Single.succeeded(wrapper);
        }, new ContentEncodingHttpServiceFilter(singletonList(gzipDefault())));
        StreamingHttpResponse response = requester.request(requester.get("/").addHeader(ACCEPT_ENCODING, "gzip"))
                .toFuture().get();
        assertThat(response.headers().get(CONTENT_ENCODING), is(gzipDefault().encodingName()));
        TestPublisherSubscriber<Object> subscriber = new TestPublisherSubscriber<>();
        toSource(response.messageBody()).subscribe(subscriber);
        subscriber.awaitSubscription().request(1);
        payload.onNext(DEFAULT_ALLOCATOR.fromAscii("abc"));
        Buffer compressed = DEFAULT_ALLOCATOR.newBuffer().writeBytes((Buffer) subscriber.takeOnNext());
        payload.onComplete();
        subscriber.awaitSubscription().request(1);
        compressed.writeBytes((Buffer) subscriber.takeOnNext());
        subscriber.awaitSubscription().request(1);
        HttpHeaders trailers = (HttpHeaders) subscriber.takeOnNext();
        subscriber.awaitOnComplete();
        assertThat(gzipDefault().decoder().deserialize(compressed, DEFAULT_ALLOCATOR).toString(US_ASCII), is("abc"));
        assertNull(trailers.get("content-digest"));
        assertThat(trailers.get(ETAG), is("W/\"v1\""));
        assertThat(trailers.get("result"), is("ok"));
        assertThat(originalTrailers.get().get("content-digest"), is("old"));
        assertThat(originalTrailers.get().get(ETAG), is("\"v1\""));
    }

    @ParameterizedTest(name = "{displayName} [{index}] trailers={0}")
    @ValueSource(booleans = {false, true})
    void independentResponsePreservesRepresentation(boolean withTrailers) throws Exception {
        HttpHeaders headers = DefaultHttpHeadersFactory.INSTANCE.newHeaders().add(CONTENT_LENGTH, "3");
        HttpHeaders originalTrailers = DefaultHttpHeadersFactory.INSTANCE.newTrailers();
        if (withTrailers) {
            originalTrailers.add("content-digest", "old").add(ETAG, "\"v1\"");
        }
        StreamingHttpResponse independent = independentResponse(headers,
                from(DEFAULT_ALLOCATOR.fromAscii("abc")), from(originalTrailers));
        StreamingHttpRequester requester = createFilter((factory, request) -> Single.succeeded(independent),
                new ContentEncodingHttpServiceFilter(singletonList(gzipDefault())));
        StreamingHttpResponse response = requester.request(requester.get("/").addHeader(ACCEPT_ENCODING, "gzip"))
                .toFuture().get();
        assertNull(response.headers().get(CONTENT_ENCODING));
        assertThat(response.headers().get(CONTENT_LENGTH), is("3"));
        Buffer payload = DEFAULT_ALLOCATOR.newBuffer();
        HttpHeaders deliveredTrailers = null;
        for (Object item : response.messageBody().toFuture().get()) {
            if (item instanceof Buffer) {
                assertNull(deliveredTrailers);
                payload.writeBytes((Buffer) item);
            } else {
                deliveredTrailers = (HttpHeaders) item;
            }
        }
        assertThat(payload.toString(US_ASCII), is("abc"));
        assertNotNull(deliveredTrailers);
        assertThat(deliveredTrailers.get("content-digest"), is(withTrailers ? "old" : null));
        assertThat(deliveredTrailers.get(ETAG), is(withTrailers ? "\"v1\"" : null));
        if (withTrailers) {
            assertThat(originalTrailers.get("content-digest"), is("old"));
            assertThat(originalTrailers.get(ETAG), is("\"v1\""));
        }
    }

    @ParameterizedTest(name = "{displayName} [{index}] outerHeaders={0}")
    @ValueSource(booleans = {false, true})
    void wrapperWithOwnHeadersPreservesRepresentation(boolean outerHeaders) throws Exception {
        StreamingHttpRequester requester = createFilter((factory, request) -> {
            StreamingHttpResponse inner = factory.ok().addHeader(CONTENT_LENGTH, "3")
                    .payloadBody(from(DEFAULT_ALLOCATOR.fromAscii("abc")));
            HttpHeaders headers = DefaultHttpHeadersFactory.INSTANCE.newHeaders().add(CONTENT_LENGTH, "3");
            StreamingHttpResponse wrapper = (StreamingHttpResponse) Proxy.newProxyInstance(
                    StreamingHttpResponse.class.getClassLoader(), new Class<?>[]{StreamingHttpResponse.class},
                    (proxy, method, args) -> {
                        if ("headers".equals(method.getName())) {
                            return headers;
                        }
                        if (outerHeaders && "toResponse".equals(method.getName())) {
                            return StreamingHttpResponses.newTransportResponse(inner.status(), inner.version(),
                                    headers, DEFAULT_ALLOCATOR, inner.messageBody(), false,
                                    DefaultHttpHeadersFactory.INSTANCE,
                                    StreamingHttpPayloadHolder.NO_AGGREGATED_PAYLOAD_LIMIT).toResponse();
                        }
                        try {
                            Object result = method.invoke(inner, args);
                            return result == inner ? proxy : result;
                        } catch (InvocationTargetException e) {
                            throw e.getCause();
                        }
                    });
            return Single.succeeded(wrapper);
        }, new ContentEncodingHttpServiceFilter(singletonList(gzipDefault())));
        HttpResponse response = requester.request(requester.get("/").addHeader(ACCEPT_ENCODING, "gzip"))
                .flatMap(StreamingHttpResponse::toResponse).toFuture().get();
        assertNull(response.headers().get(CONTENT_ENCODING));
        assertThat(response.headers().get(CONTENT_LENGTH), is("3"));
        assertThat(response.payloadBody().toString(US_ASCII), is("abc"));
    }

    private static StreamingHttpResponse independentResponse(HttpHeaders headers, Publisher<Buffer> originalPayload,
                                                             Publisher<HttpHeaders> originalTrailers) {
        AtomicReference<Publisher<Buffer>> payload = new AtomicReference<>(originalPayload);
        AtomicReference<Publisher<HttpHeaders>> trailers = new AtomicReference<>(originalTrailers);
        return (StreamingHttpResponse) Proxy.newProxyInstance(StreamingHttpResponse.class.getClassLoader(),
                new Class<?>[]{StreamingHttpResponse.class}, (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "status":
                            return HttpResponseStatus.OK;
                        case "headers":
                            return headers;
                        case "messageBody":
                            return payload.get().cast(Object.class).concat(trailers.get());
                        case "payloadBody":
                            return payload.get();
                        case "transformPayloadBody":
                            @SuppressWarnings("unchecked")
                            UnaryOperator<Publisher<Buffer>> operator = (UnaryOperator<Publisher<Buffer>>) args[0];
                            payload.set(operator.apply(payload.get()));
                            return proxy;
                        case "transform":
                            @SuppressWarnings("unchecked")
                            TrailersTransformer<Object, Buffer> transformer =
                                    (TrailersTransformer<Object, Buffer>) args[0];
                            Object state = transformer.newState();
                            payload.set(payload.get().map(buffer -> transformer.accept(state, buffer)));
                            trailers.set(trailers.get().map(t -> transformer.payloadComplete(state, t)));
                            return proxy;
                        default:
                            throw new UnsupportedOperationException(method.getName());
                    }
                });
    }

    @ParameterizedTest(name = "{displayName} [{index}] {0}, {1}")
    @CsvSource({
            "gzip, '\"v1\"', 'W/\"v1\"'",
            "gzip, 'W/\"v1\"', 'W/\"v1\"'",
            "identity, '\"v1\"', '\"v1\"'"
    })
    void trailerETagReflectsSelectedCoding(String accept, String tag, String expected) throws Exception {
        StreamingHttpRequester requester = createFilter((factory, request) -> Single.succeeded(factory.ok()
                .addHeader(TRAILER, ETAG).payloadBody(from(DEFAULT_ALLOCATOR.fromAscii("abc")))
                .transform(new StatelessTrailersTransformer<Buffer>() {
                    @Override
                    protected HttpHeaders payloadComplete(HttpHeaders trailers) {
                        return trailers.add(ETAG, tag);
                    }
                })), new ContentEncodingHttpServiceFilter(singletonList(gzipDefault())));
        HttpResponse response = requester.request(requester.get("/").addHeader(ACCEPT_ENCODING, "br")
                .addHeader(ACCEPT_ENCODING, accept)).flatMap(StreamingHttpResponse::toResponse).toFuture().get();
        assertThat(response.headers().get(CONTENT_ENCODING, "identity").toString(), is(accept));
        assertThat(response.headers().get(ETAG), is(nullValue()));
        assertThat(response.trailers().get(ETAG).toString(), is(expected));
    }

    @Test
    void compressionPreservesSharedTrailersForIdentityResponse() throws Exception {
        HttpHeaders shared = DefaultHttpHeadersFactory.INSTANCE.newTrailers()
                .add(ETAG, "\"v1\"").add("content-digest", "a").add("repr-digest", "b");
        StreamingHttpRequester requester = createFilter((factory, request) -> Single.succeeded(factory.ok()
                .payloadBody(from(DEFAULT_ALLOCATOR.fromAscii("abc")))
                .transform(new StatelessTrailersTransformer<Buffer>() {
                    @Override
                    protected HttpHeaders payloadComplete(HttpHeaders trailers) {
                        return shared;
                    }
                })), new ContentEncodingHttpServiceFilter(singletonList(gzipDefault())));
        HttpResponse compressed = requester.request(requester.get("/").addHeader(ACCEPT_ENCODING, "gzip"))
                .flatMap(StreamingHttpResponse::toResponse).toFuture().get();
        assertThat(compressed.trailers().get("content-digest"), is(nullValue()));
        assertThat(compressed.trailers().get("repr-digest"), is(nullValue()));
        HttpResponse plain = requester.request(requester.get("/").addHeader(ACCEPT_ENCODING, "identity"))
                .flatMap(StreamingHttpResponse::toResponse).toFuture().get();
        assertThat(plain.trailers().get(ETAG), is("\"v1\""));
        assertThat(plain.trailers().get("content-digest"), is("a"));
        assertThat(plain.trailers().get("repr-digest"), is("b"));
        assertThat(compressed.trailers().get(ETAG).toString(), is("W/\"v1\""));
    }

    @Test
    void compressionCompletesBeforeDelayedTrailers() throws Exception {
        TestPublisher<Buffer> payload = new TestPublisher<>();
        StreamingHttpRequester requester = createFilter((factory, request) -> Single.succeeded(factory.ok()
                .payloadBody(payload).transform(new StatelessTrailersTransformer<Buffer>() {
                    @Override
                    protected HttpHeaders payloadComplete(HttpHeaders trailers) {
                        return trailers.add("result", "ok").add(ETAG, "\"v1\"");
                    }
                })), new ContentEncodingHttpServiceFilter(singletonList(gzipDefault())));
        Future<HttpResponse> pending = requester.request(requester.get("/").addHeader(ACCEPT_ENCODING, "gzip"))
                .flatMap(StreamingHttpResponse::toResponse).toFuture();
        payload.onNext(DEFAULT_ALLOCATOR.fromAscii("abc"));
        payload.onComplete();
        HttpResponse response = pending.get();
        assertThat(response.trailers().get("result"), is("ok"));
        assertThat(response.trailers().get(ETAG).toString(), is("W/\"v1\""));
        assertThat(gzipDefault().decoder().deserialize(response.payloadBody(), DEFAULT_ALLOCATOR).toString(US_ASCII),
                is("abc"));
    }

    @ParameterizedTest(name = "{displayName} [{index}] trailers={0}")
    @ValueSource(booleans = {false, true})
    void compressedResponseRespectsTrailerDemand(boolean trailers) throws Exception {
        TestPublisher<Object> source = new TestPublisher<>();
        TestPublisherSubscriber<Object> subscriber = subscribeToCompressedResponse(source, "gzip");
        subscriber.awaitSubscription().request(1);
        source.onNext(DEFAULT_ALLOCATOR.fromAscii("abc"));
        assertThat(subscriber.takeOnNext(), is(instanceOf(Buffer.class)));
        subscriber.awaitSubscription().request(1);
        if (trailers) {
            source.onNext(DefaultHttpHeadersFactory.INSTANCE.newTrailers().add("result", "ok"));
        }
        source.onComplete();
        assertThat(subscriber.takeOnNext(), is(instanceOf(Buffer.class)));
        if (trailers) {
            subscriber.awaitSubscription().request(1);
            assertThat(((HttpHeaders) subscriber.takeOnNext()).get("result"), is("ok"));
        }
        subscriber.awaitOnComplete();
    }

    @ParameterizedTest(name = "{displayName} [{index}] trailers={0}")
    @ValueSource(booleans = {false, true})
    void compressionPreservesSourceFailure(boolean trailers) throws Exception {
        TestPublisher<Object> source = new TestPublisher<>();
        TestPublisherSubscriber<Object> subscriber = subscribeToCompressedResponse(source, "x-gzip");
        subscriber.awaitSubscription().request(3);
        source.onNext(DEFAULT_ALLOCATOR.fromAscii("abc"));
        assertThat(subscriber.takeOnNext(), is(instanceOf(Buffer.class)));
        if (trailers) {
            source.onNext(DefaultHttpHeadersFactory.INSTANCE.newTrailers().add("result", "ok"));
        }
        source.onError(DELIBERATE_EXCEPTION);
        assertThat(subscriber.awaitOnError(), is(DELIBERATE_EXCEPTION));
    }

    private TestPublisherSubscriber<Object> subscribeToCompressedResponse(TestPublisher<Object> source, String accept)
            throws Exception {
        HttpHeadersFactory headers = DefaultHttpHeadersFactory.INSTANCE;
        StreamingHttpRequester requester = createFilter((factory, request) -> Single.succeeded(
                StreamingHttpResponses.newTransportResponse(HttpResponseStatus.OK, HttpProtocolVersion.HTTP_2_0,
                        headers.newHeaders(), DEFAULT_ALLOCATOR, source, false, headers)),
                new ContentEncodingHttpServiceFilter(singletonList(gzipDefault())));
        StreamingHttpResponse response = requester.request(requester.get("/").addHeader(ACCEPT_ENCODING, accept))
                .toFuture().get();
        TestPublisherSubscriber<Object> subscriber = new TestPublisherSubscriber<>();
        toSource(response.messageBody()).subscribe(subscriber);
        return subscriber;
    }

    @Test
    void resetContentDoesNotGenerateEncodedBody() throws Exception {
        StreamingHttpRequester requester = createFilter((factory, request) -> Single.succeeded(factory.resetContent()),
                new ContentEncodingHttpServiceFilter(singletonList(gzipDefault())));
        StreamingHttpResponse response = requester.request(requester.get("/").addHeader(ACCEPT_ENCODING, "gzip"))
                .toFuture().get();
        assertThat(response.headers().get(CONTENT_ENCODING), is(nullValue()));
        assertThat(response.headers().get(VARY), is(nullValue()));
        assertThat(response.toResponse().toFuture().get().payloadBody().readableBytes(), is(0));
    }

    @Test
    void partialContentPreservesRangeAndValidator() throws Exception {
        StreamingHttpRequester requester = createFilter((factory, request) -> Single.succeeded(factory.partialContent()
                .addHeader(CONTENT_RANGE, "bytes 0-2/10").addHeader(CONTENT_LENGTH, "3").addHeader(ETAG, "W/\"v1\"")
                .payloadBody(from(DEFAULT_ALLOCATOR.fromAscii("abc")))),
                new ContentEncodingHttpServiceFilter(singletonList(gzipDefault())));
        HttpResponse response = requester.request(requester.get("/").addHeader(ACCEPT_ENCODING, "br")
                .addHeader(ACCEPT_ENCODING, "gzip")).flatMap(StreamingHttpResponse::toResponse).toFuture().get();
        assertThat(response.headers().get(CONTENT_ENCODING), is(nullValue()));
        assertThat(response.headers().get(VARY), is(ACCEPT_ENCODING));
        assertThat(response.headers().get(CONTENT_RANGE), is("bytes 0-2/10"));
        assertThat(response.headers().get(CONTENT_LENGTH), is("3"));
        assertThat(response.headers().get(ETAG), is("W/\"v1\""));
        assertThat(response.payloadBody().toString(US_ASCII), is("abc"));
    }

    @ParameterizedTest(name = "{displayName} [{index}] {0}, {1}")
    @CsvSource({
            "'identity;q=0, gzip', '\"v1\"', identity",
            "gzip, '\"v1\" ', identity",
            "gzip, 'W/\"v1\"', gzip",
            "gzip;q=0, '\"v1\"', identity"
    })
    void strongETagPreventsCompression(String accept, String tag, String coding) throws Exception {
        StreamingHttpRequester requester = createFilter((factory, request) -> Single.succeeded(factory.ok()
                .addHeader(ETAG, tag).payloadBody(from(DEFAULT_ALLOCATOR.fromAscii("abc")))),
                new ContentEncodingHttpServiceFilter(singletonList(gzipDefault())));
        StreamingHttpResponse response = requester.request(requester.get("/").addHeader(ACCEPT_ENCODING, accept))
                .toFuture().get();
        assertThat(response.headers().get(CONTENT_ENCODING, "identity").toString(), is(coding));
        assertThat(response.headers().get(ETAG).toString(), is(tag));
        response.payloadBody().ignoreElements().toFuture().get();
    }

    @Test
    void weakeningPreservesOpaqueTrailerTagBytes() throws Exception {
        CharSequence tag = CharSequences.newAsciiString(
                DEFAULT_RO_ALLOCATOR.wrap(new byte[]{' ', '"', (byte) 0xe9, '"'}));
        StreamingHttpRequester requester = createFilter((factory, request) -> Single.succeeded(factory.ok()
                .payloadBody(from(DEFAULT_ALLOCATOR.fromAscii("abc")))
                .transform(new StatelessTrailersTransformer<Buffer>() {
                    @Override
                    protected HttpHeaders payloadComplete(HttpHeaders trailers) {
                        return trailers.add(ETAG, tag);
                    }
                })), new ContentEncodingHttpServiceFilter(singletonList(gzipDefault())));
        HttpResponse response = requester.request(requester.get("/").addHeader(ACCEPT_ENCODING, "gzip"))
                .flatMap(StreamingHttpResponse::toResponse).toFuture().get();
        assertThat(CharSequences.contentEquals(response.trailers().get(ETAG), "W/\"\u00e9\""), is(true));
    }

    @ParameterizedTest(name = "{displayName} [{index}] head={0}, accept={1}")
    @CsvSource({"true, gzip", "false, gzip", "true, identity", "false, identity"})
    void headAndNotModifiedReflectGetMetadata(boolean head, String accept) throws Exception {
        StreamingHttpRequester requester = createFilter((factory, request) -> Single.succeeded(
                (head ? factory.ok() : factory.notModified()).addHeader(ETAG, "W/\"v1\"")
                        .addHeader(CONTENT_LENGTH, "3")),
                new ContentEncodingHttpServiceFilter(singletonList(gzipDefault())));
        StreamingHttpRequest request = head ?
                requester.newRequest(HttpRequestMethod.of("HEAD", HttpRequestMethod.HEAD.properties()), "/") :
                requester.get("/");
        StreamingHttpResponse response = requester.request(request.addHeader(ACCEPT_ENCODING, accept))
                .toFuture().get();
        boolean encoded = "gzip".equals(accept);
        assertThat(response.headers().get(VARY), is(ACCEPT_ENCODING));
        assertThat(response.headers().get(CONTENT_ENCODING), is(nullValue()));
        assertThat(response.headers().get(ETAG).toString(), is("W/\"v1\""));
        assertThat(response.headers().get(CONTENT_LENGTH), is(encoded ? null : "3"));
    }

    @Test
    void successfulConnectSkipsNegotiation() throws Exception {
        StreamingHttpRequester requester = createFilter((factory, request) -> Single.succeeded(factory.ok()),
                new ContentEncodingHttpServiceFilter(singletonList(gzipDefault())));
        HttpRequestMethod connect = HttpRequestMethod.of("CONNECT", HttpRequestMethod.CONNECT.properties());
        StreamingHttpResponse response = requester.request(requester.newRequest(connect, "example.com:443")
                .addHeader(ACCEPT_ENCODING, "gzip")).toFuture().get();
        assertThat(response.headers().get(VARY), is(nullValue()));
        assertThat(response.headers().get(CONTENT_ENCODING), is(nullValue()));
    }

    @Test
    void explicitExclusionInAnotherFieldOverridesWildcard() throws Exception {
        StreamingHttpRequester requester = createFilter((factory, request) -> Single.succeeded(factory.ok()),
                new ContentEncodingHttpServiceFilter(asList(gzipDefault(), deflateDefault())));
        StreamingHttpResponse response = requester.request(requester.get("/").addHeader(ACCEPT_ENCODING, "*")
                .addHeader(ACCEPT_ENCODING, "gzip;q=0")).toFuture().get();
        assertThat(response.headers().get(CONTENT_ENCODING).toString(), is("deflate"));
    }

    @Test
    void testMatchAndRemoveEncodingFirst() {
        List<CharSequence> supportedDecoders = new ArrayList<>();
        supportedDecoders.add("foo");
        supportedDecoders.add("deflate");
        HttpHeaders headers = DefaultHttpHeadersFactory.INSTANCE.newHeaders();
        headers.add(CONTENT_ENCODING, CharSequences.newAsciiString(" deflate , gzip "));
        CharSequence match = matchAndRemoveEncoding(supportedDecoders, identity(),
                headers.valuesIterator(CONTENT_ENCODING), headers);
        assertThat("unexpected match: " + match, contentEqualsIgnoreCase(match, "deflate"), is(true));
        CharSequence contentEncoding = headers.get(CONTENT_ENCODING);
        assertThat("unexpected header: " + contentEncoding, contentEqualsIgnoreCase(contentEncoding, " gzip "),
                is(true));
    }

    @Test
    void testMatchAndRemoveEncodingLastDoesNotMatch() {
        List<CharSequence> supportedDecoders = new ArrayList<>();
        supportedDecoders.add("gzip");
        HttpHeaders headers = DefaultHttpHeadersFactory.INSTANCE.newHeaders();
        headers.add(CONTENT_ENCODING, CharSequences.newAsciiString(" deflate , gzip "));
        CharSequence match = matchAndRemoveEncoding(supportedDecoders, identity(),
                headers.valuesIterator(CONTENT_ENCODING), headers);
        assertThat("unexpected match: " + match, match, nullValue());
        CharSequence contentEncoding = headers.get(CONTENT_ENCODING);
        assertThat("unexpected header: " + contentEncoding,
                contentEqualsIgnoreCase(contentEncoding, " deflate , gzip "), is(true));
    }

    @Test
    void testMatchAndRemoveEncodingMiddleDoesNotMatch() {
        List<CharSequence> supportedDecoders = new ArrayList<>();
        supportedDecoders.add("foo");
        HttpHeaders headers = DefaultHttpHeadersFactory.INSTANCE.newHeaders();
        headers.add(CONTENT_ENCODING, CharSequences.newAsciiString(" deflate , foo , gzip "));
        CharSequence match = matchAndRemoveEncoding(supportedDecoders, identity(),
                headers.valuesIterator(CONTENT_ENCODING), headers);
        assertThat("unexpected match: " + match, match, nullValue());
        CharSequence contentEncoding = headers.get(CONTENT_ENCODING);
        assertThat("unexpected header: " + contentEncoding,
                contentEqualsIgnoreCase(contentEncoding, " deflate , foo , gzip "), is(true));
    }

    @ParameterizedTest(name = "{displayName} [{index}] {0}")
    @EnumSource(SecurityType.class)
    void contentLengthRemovedOnEncode(final SecurityType security) throws Exception {
        setUp(security);
        StreamingHttpRequester requester = createFilter((respFactory, request) -> {
            try {
                assertContentLength(request.headers(), request.payloadBody());
            } catch (Exception e) {
                return failed(e);
            }

            Buffer responseBuf = DEFAULT_ALLOCATOR.fromAscii("aaaaaaaaaaaaaaaa");
            return Single.succeeded(respFactory.ok().payloadBody(from(responseBuf))
                    .addHeader(CONTENT_LENGTH, String.valueOf(responseBuf.readableBytes())));
        }, new ContentEncodingHttpServiceFilter(asList(gzipDefault(), identityEncoder()),
                new BufferDecoderGroupBuilder()
                        .add(gzipDefault())
                        .add(identityEncoder(), false).build()));
        StreamingHttpRequest request;
        StreamingHttpResponse response;

        // Simulate the user (or earlier filter) setting the content length before compression.
        request = requester.post("/foo");
        String payloadBody = "bbbbbbbbbbbbbbbbbbb";
        request.payloadBody(from(requester.executionContext().bufferAllocator().fromAscii(payloadBody)));
        request.headers().add(CONTENT_LENGTH, String.valueOf(payloadBody.length()));
        request.headers().add(ACCEPT_ENCODING, "gzip"); // Client supports compression.
        request.contentEncoding(gzipDefault());
        response = requester.request(request).toFuture().get();
        assertNull(response.headers().get(CONTENT_LENGTH)); // 'Content-Length' must have been removed.
        assertThat(response.headers().get(CONTENT_ENCODING).toString(), is("gzip"));
        HttpResponse compressed = response.toResponse().toFuture().get();
        assertThat(gzipDefault().decoder().deserialize(compressed.payloadBody(), DEFAULT_ALLOCATOR).toString(US_ASCII),
                is("aaaaaaaaaaaaaaaa"));

        // Simulate the user (or earlier filter) setting the content length before the compression stage,
        // but the client does not support compression so the stage is skipped.
        request = requester.post("/foo");
        request.payloadBody(from(requester.executionContext().bufferAllocator().fromAscii(payloadBody)));
        request.headers().add(CONTENT_LENGTH, String.valueOf(payloadBody.length()));
        // Client does NOT support compression.
        request.contentEncoding(gzipDefault());
        response = requester.request(request).toFuture().get();
        assertNotNull(response.headers().get(CONTENT_LENGTH)); // 'Content-Length' must be preserved.
        assertNull(response.headers().get(CONTENT_ENCODING));
        assertContentLength(response.headers(), response.payloadBody());
    }
}
