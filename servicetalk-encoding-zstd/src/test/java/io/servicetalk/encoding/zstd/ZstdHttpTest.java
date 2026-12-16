/*
 * Copyright © 2026 Apple Inc. and the ServiceTalk project authors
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
package io.servicetalk.encoding.zstd;

import io.servicetalk.http.api.BlockingHttpClient;
import io.servicetalk.http.api.ContentEncodingHttpServiceFilter;
import io.servicetalk.http.api.HttpProtocolConfig;
import io.servicetalk.http.api.HttpResponse;
import io.servicetalk.http.api.HttpServerContext;
import io.servicetalk.http.api.StreamingHttpServiceFilterFactory;
import io.servicetalk.http.netty.HttpClients;
import io.servicetalk.http.netty.HttpServers;

import com.github.luben.zstd.Zstd;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static io.servicetalk.concurrent.api.Publisher.from;
import static io.servicetalk.concurrent.api.Single.succeeded;
import static io.servicetalk.encoding.zstd.ZstdBufferEncoders.zstdDefault;
import static io.servicetalk.http.api.HttpHeaderNames.ACCEPT_ENCODING;
import static io.servicetalk.http.api.HttpHeaderNames.CONTENT_ENCODING;
import static io.servicetalk.http.api.HttpHeaderNames.CONTENT_LENGTH;
import static io.servicetalk.http.api.HttpHeaderNames.VARY;
import static io.servicetalk.http.api.HttpProtocolVersion.HTTP_1_1;
import static io.servicetalk.http.api.HttpProtocolVersion.HTTP_2_0;
import static io.servicetalk.http.api.HttpResponseStatus.NO_CONTENT;
import static io.servicetalk.http.api.HttpResponseStatus.OK;
import static io.servicetalk.http.netty.HttpProtocolConfigs.h1Default;
import static io.servicetalk.http.netty.HttpProtocolConfigs.h2Default;
import static io.servicetalk.transport.netty.internal.AddressUtils.localAddress;
import static io.servicetalk.transport.netty.internal.AddressUtils.serverHostAndPort;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static java.util.Collections.singletonList;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;

class ZstdHttpTest {
    @ParameterizedTest(name = "{displayName} [{index}] http2={0}, deferred={1}")
    @CsvSource({"false, false", "true, false", "false, true", "true, true"})
    void negotiatesResponseEncoding(boolean http2, boolean deferred) throws Exception {
        HttpProtocolConfig protocol = http2 ? h2Default() : h1Default();
        StreamingHttpServiceFilterFactory filter = deferred ?
                service -> new ContentEncodingHttpServiceFilter(singletonList(zstdDefault())).create(service) :
                new ContentEncodingHttpServiceFilter(singletonList(zstdDefault()));
        try (HttpServerContext server = HttpServers.forAddress(localAddress(0))
                .protocols(protocol)
                .appendServiceFilter(filter)
                .listenStreamingAndAwait((ctx, req, factory) -> {
                    if ("/empty".equals(req.path())) {
                        return succeeded(factory.noContent());
                    }
                    return succeeded(factory.ok().payloadBody(from(
                            ctx.executionContext().bufferAllocator().fromAscii("hello "),
                            ctx.executionContext().bufferAllocator().fromAscii("world")))
                            .addHeader(CONTENT_LENGTH, "11"));
                });
             BlockingHttpClient client = HttpClients.forSingleAddress(serverHostAndPort(server))
                     .protocols(protocol).buildBlocking()) {
            HttpResponse encoded = client.request(client.get("/").addHeader(ACCEPT_ENCODING, "gzip, ZsTd"));
            assertThat(encoded.version(), is(http2 ? HTTP_2_0 : HTTP_1_1));
            assertThat(encoded.status(), is(OK));
            assertThat(encoded.headers().get(CONTENT_ENCODING).toString(), is("zstd"));
            assertThat(encoded.headers().get(VARY).toString(), is(ACCEPT_ENCODING.toString()));
            CharSequence length = encoded.headers().get(CONTENT_LENGTH);
            if (length != null) {
                assertThat(length.toString(), is(Integer.toString(encoded.payloadBody().readableBytes())));
            }
            byte[] expected = "hello world".getBytes(US_ASCII);
            assertThat(Zstd.decompress(encoded.payloadBody().toByteArray(), expected.length), equalTo(expected));

            for (String accept : new String[]{"gzip", "zstd-other", "zstd;q=0", "*, zstd;q=0", "zstd;q=0, *",
                    "identity, zstd;q=0.1", "zstd, zstd;q=0", "*;q=0, *"}) {
                HttpResponse plain = client.request(client.get("/").addHeader(ACCEPT_ENCODING, accept));
                assertThat(accept, plain.headers().get(CONTENT_ENCODING), is(nullValue()));
                assertThat(accept, plain.headers().get(VARY).toString(), is(ACCEPT_ENCODING.toString()));
                assertThat(accept, plain.payloadBody().toByteArray(), equalTo(expected));
            }

            HttpResponse repeated = client.request(client.get("/").addHeader(ACCEPT_ENCODING, "*")
                    .addHeader(ACCEPT_ENCODING, "zstd;q=0"));
            assertThat(repeated.headers().get(CONTENT_ENCODING), is(nullValue()));
            assertThat(repeated.payloadBody().toByteArray(), equalTo(expected));

            HttpResponse preferred = client.request(client.get("/").addHeader(ACCEPT_ENCODING, "identity")
                    .addHeader(ACCEPT_ENCODING, "zstd;q=0.1"));
            assertThat(preferred.headers().get(CONTENT_ENCODING), is(nullValue()));
            assertThat(preferred.payloadBody().toByteArray(), equalTo(expected));

            HttpResponse absent = client.request(client.get("/"));
            assertThat(absent.headers().get(CONTENT_ENCODING), is(nullValue()));
            assertThat(absent.headers().get(VARY).toString(), is(ACCEPT_ENCODING.toString()));
            assertThat(absent.payloadBody().toByteArray(), equalTo(expected));

            HttpResponse empty = client.request(client.get("/empty").addHeader(ACCEPT_ENCODING, "zstd"));
            assertThat(empty.status(), is(NO_CONTENT));
            assertThat(empty.headers().get(CONTENT_ENCODING), is(nullValue()));
            assertThat(empty.headers().get(VARY), is(nullValue()));
            assertThat(empty.payloadBody().readableBytes(), is(0));
        }
    }
}
