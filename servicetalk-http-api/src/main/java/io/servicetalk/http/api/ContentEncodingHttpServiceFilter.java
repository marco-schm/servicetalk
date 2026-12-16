/*
 * Copyright © 2020-2026 Apple Inc. and the ServiceTalk project authors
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

import io.servicetalk.buffer.api.CharSequences;
import io.servicetalk.concurrent.api.Single;
import io.servicetalk.encoding.api.BufferDecoder;
import io.servicetalk.encoding.api.BufferDecoderGroup;
import io.servicetalk.encoding.api.BufferEncoder;
import io.servicetalk.encoding.api.EmptyBufferDecoderGroup;
import io.servicetalk.encoding.api.internal.InitializableBufferEncoder;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import javax.annotation.Nullable;

import static io.servicetalk.buffer.api.CharSequences.regionMatches;
import static io.servicetalk.concurrent.api.Single.succeeded;
import static io.servicetalk.encoding.api.Identity.identityEncoder;
import static io.servicetalk.http.api.HeaderUtils.containsCommaSeparatedValueIgnoreCase;
import static io.servicetalk.http.api.HttpHeaderNames.ACCEPT_ENCODING;
import static io.servicetalk.http.api.HttpHeaderNames.CONTENT_ENCODING;
import static io.servicetalk.http.api.HttpHeaderNames.CONTENT_LENGTH;
import static io.servicetalk.http.api.HttpHeaderNames.ETAG;
import static io.servicetalk.http.api.HttpHeaderNames.TRAILER;
import static io.servicetalk.http.api.HttpHeaderNames.VARY;
import static io.servicetalk.http.api.HttpRequestMethod.CONNECT;
import static io.servicetalk.http.api.HttpRequestMethod.HEAD;
import static io.servicetalk.http.api.HttpResponseStatus.NOT_MODIFIED;
import static io.servicetalk.http.api.HttpResponseStatus.NO_CONTENT;
import static io.servicetalk.http.api.HttpResponseStatus.PARTIAL_CONTENT;
import static io.servicetalk.http.api.HttpResponseStatus.RESET_CONTENT;
import static io.servicetalk.http.api.HttpResponseStatus.StatusClass.INFORMATIONAL_1XX;
import static io.servicetalk.http.api.HttpResponseStatus.StatusClass.SUCCESSFUL_2XX;
import static java.util.Objects.requireNonNull;

/**
 * A {@link StreamingHttpService} that adds encoding / decoding functionality for responses and requests respectively,
 * as these are specified by the spec
 * <a href="https://tools.ietf.org/html/rfc7231#section-3.1.2.2">Content-Encoding</a>.
 *
 * <p>
 * Response negotiation honors explicit preferences for {@code identity} even when the list of compressors
 * omits it. An explicit exclusion takes precedence over a wildcard or a repeated positive weight.
 * If no encoding matches, the filter passes the response through without adding a content coding.
 * <p>
 * The filter skips partial responses and responses with a {@code Content-Encoding} or a strong ETag
 * header. Use a weak ETag if the same validator can describe compressed and uncompressed variants.
 * A strong ETag received in trailers after compression starts is weakened for the compressed response.
 * The filter cannot infer this when HEAD or 304 supplies the ETag in a header. To keep validators
 * consistent, send the strong ETag in a header on all three responses or use the same weak ETag throughout.
 * <p>
 * The filter preserves responses with a {@code Content-Digest} or {@code Repr-Digest} header or a
 * {@code Trailer} field announcing either digest. Once compression starts, the filter discards unannounced
 * digest trailers because they describe the original bytes. To send a digest of a compressed response,
 * compute it after compression.
 * <p>
 * To keep compressed data ahead of trailers, the filter needs access to a standard ServiceTalk response.
 * Wrappers must expose its headers and message body unchanged and synchronously delegate
 * {@link StreamingHttpResponse#transformPayloadBody(java.util.function.UnaryOperator)} with the original
 * operator. The filter skips compression for other implementations. Read-only headers may also prevent
 * adding {@code Vary}.
 * When compression is skipped, the filter passes the response through even if the request
 * specifies {@code identity;q=0}. Services that require strict negotiation must handle an unacceptable
 * response before returning it.
 * <p>
 * Append filters that need to see compressed requests or responses before this filter. Append filters
 * that need to see the uncompressed payload after it.
 */
public final class ContentEncodingHttpServiceFilter implements StreamingHttpServiceFilterFactory {
    private static final CharSequence CONTENT_DIGEST = CharSequences.newAsciiString("content-digest");
    private static final CharSequence REPR_DIGEST = CharSequences.newAsciiString("repr-digest");

    private final BufferDecoderGroup decompressors;
    private final List<BufferEncoder> compressors;

    /**
     * Create a new instance and specify the supported compression (matched against
     * {@link HttpHeaderNames#ACCEPT_ENCODING}). The order of entries may impact the selection preference.
     *
     * @param compressors used to compress server responses if client accepts them.
     */
    public ContentEncodingHttpServiceFilter(final List<BufferEncoder> compressors) {
        this(compressors, EmptyBufferDecoderGroup.INSTANCE);
    }

    /**
     * Create a new instance and specify the supported decompression (matched against
     * {@link HttpHeaderNames#CONTENT_ENCODING}) and compression (matched against
     * {@link HttpHeaderNames#ACCEPT_ENCODING}). The order of entries may impact the selection preference.
     *
     * @param compressors used to compress server responses if client accepts them.
     * @param decompressors used to decompress client requests if compressed.
     */
    public ContentEncodingHttpServiceFilter(final List<BufferEncoder> compressors,
                                            final BufferDecoderGroup decompressors) {
        this.decompressors = requireNonNull(decompressors);
        this.compressors = requireNonNull(compressors);
    }

    @Override
    public StreamingHttpServiceFilter create(final StreamingHttpService service) {
        for (BufferEncoder encoder : compressors) {
            if (encoder instanceof InitializableBufferEncoder) {
                ((InitializableBufferEncoder) encoder).initialize();
            }
        }
        return new StreamingHttpServiceFilter(service) {
            @Override
            public Single<StreamingHttpResponse> handle(final HttpServiceContext ctx,
                                                        final StreamingHttpRequest request,
                                                        final StreamingHttpResponseFactory responseFactory) {
                return Single.defer(() -> {
                    final StreamingHttpRequest requestDecompressed;
                    Iterator<? extends CharSequence> contentEncodingItr =
                            request.headers().valuesIterator(CONTENT_ENCODING);
                    final boolean hasContentEncoding = contentEncodingItr.hasNext();
                    if (hasContentEncoding) {
                        BufferDecoder decoder = matchAndRemoveEncoding(decompressors.decoders(),
                                BufferDecoder::encodingName, contentEncodingItr, request.headers());
                        if (decoder == null) {
                            return succeeded(responseFactory.unsupportedMediaType()).shareContextOnSubscribe();
                        }

                        // After we decode the content length is unlikely to still be correct, remove it!
                        request.headers().remove(CONTENT_LENGTH);
                        requestDecompressed = request.transformPayloadBody(pub ->
                                decoder.streamingDecoder().deserialize(pub, ctx.executionContext().bufferAllocator()));
                    } else {
                        requestDecompressed = request;
                    }

                    return delegate().handle(ctx, requestDecompressed, responseFactory).map(response -> {
                        if (!canVary(request.method(), response.status().code())) {
                            return response;
                        }

                        // A cache must distinguish negotiated responses even when this request gets identity.
                        HttpHeaders headers = response.headers();
                        if (headers == EmptyHttpHeaders.INSTANCE) {
                            return response;
                        }
                        if (!containsCommaSeparatedValueIgnoreCase(headers, VARY, ACCEPT_ENCODING) &&
                                !containsCommaSeparatedValueIgnoreCase(headers, VARY, "*")) {
                            try {
                                headers.add(VARY, ACCEPT_ENCODING);
                            } catch (UnsupportedOperationException readOnly) {
                                return response;
                            }
                        }
                        // HEAD and 304 may omit digests that prevent compression of the corresponding GET.
                        // Preserve strong ETag headers consistently across all three responses.
                        if (response.status().code() == PARTIAL_CONTENT.code() ||
                                headers.contains(CONTENT_ENCODING) || strongETag(headers) != null) {
                            return response;
                        }
                        CharSequence accept = acceptEncoding(request.headers());
                        if (accept == null) {
                            return response;
                        }
                        BufferEncoder encoder = AcceptEncoding.negotiate(accept, compressors);
                        if (encoder == null || identityEncoder().equals(encoder) || hasDigest(headers)) {
                            return response;
                        }

                        // HEAD and 304 describe the selected representation without sending its payload.
                        boolean metadataOnly = HEAD.equals(request.method()) ||
                                response.status().code() == NOT_MODIFIED.code();
                        CharSequence coding = metadataOnly ? null :
                                AcceptEncoding.responseCoding(accept, encoder.encodingName());
                        StreamingHttpPayloadHolder.transformResponse(response, headers, holder -> {
                            try {
                                headers.remove(CONTENT_LENGTH);
                                if (coding == null) {
                                    return;
                                }
                                headers.add(CONTENT_ENCODING, coding);
                            } catch (UnsupportedOperationException readOnly) {
                                // A read-only response may already have the required Vary field.
                                return;
                            }
                            holder.transformPayloadAndTrailers(
                                    bufPub -> encoder.streamingEncoder().serialize(bufPub,
                                            ctx.executionContext().bufferAllocator()),
                                    ContentEncodingHttpServiceFilter::trailersForCompressedResponse);
                        });
                        return response;
                    }).shareContextOnSubscribe();
                });
            }
        };
    }

    @Override
    public HttpExecutionStrategy requiredOffloads() {
        // No influence since we do not block.
        return HttpExecutionStrategies.offloadNone();
    }

    @Nullable
    private static CharSequence acceptEncoding(HttpHeaders headers) {
        Iterator<? extends CharSequence> values = headers.valuesIterator(ACCEPT_ENCODING);
        if (!values.hasNext()) {
            return null;
        }
        CharSequence first = values.next();
        if (!values.hasNext()) {
            return first;
        }
        // A later field line may exclude a coding otherwise matched by an earlier wildcard.
        StringBuilder all = new StringBuilder(first);
        do {
            all.append(',').append(values.next());
        } while (values.hasNext());
        return all;
    }

    private static HttpHeaders trailersForCompressedResponse(HttpHeaders trailers, HttpHeadersFactory factory) {
        if (!trailers.contains(ETAG) && !trailers.contains(CONTENT_DIGEST) && !trailers.contains(REPR_DIGEST)) {
            return trailers;
        }
        // The service may reuse the original trailers for an uncompressed response.
        HttpHeaders encoded = factory.newTrailers();
        for (Map.Entry<CharSequence, CharSequence> field : trailers) {
            if (!isDigest(field.getKey())) {
                encoded.add(field.getKey(), field.getValue());
            }
        }
        CharSequence tag = strongETag(encoded);
        if (tag != null) {
            // An opaque tag can contain non-ASCII bytes that an ASCII buffer's toString() cannot decode.
            encoded.set(ETAG, new StringBuilder(tag.length() + 2).append("W/").append(tag).toString());
        }
        return encoded;
    }

    private static boolean hasDigest(HttpHeaders headers) {
        if (headers.contains(CONTENT_DIGEST) || headers.contains(REPR_DIGEST)) {
            return true;
        }
        Iterator<? extends CharSequence> values = headers.valuesIterator(TRAILER);
        while (values.hasNext()) {
            for (String token : values.next().toString().split(",")) {
                if (isDigest(token.trim())) {
                    return true;
                }
            }
        }
        return false;
    }

    private static boolean isDigest(CharSequence name) {
        return CharSequences.contentEqualsIgnoreCase(name, CONTENT_DIGEST) ||
                CharSequences.contentEqualsIgnoreCase(name, REPR_DIGEST);
    }

    @Nullable
    private static CharSequence strongETag(HttpHeaders headers) {
        CharSequence tag = headers.get(ETAG);
        if (tag == null) {
            return null;
        }
        int start = 0;
        int end = tag.length();
        while (start < end && (tag.charAt(start) == ' ' || tag.charAt(start) == '\t')) {
            ++start;
        }
        while (end > start && (tag.charAt(end - 1) == ' ' || tag.charAt(end - 1) == '\t')) {
            --end;
        }
        if (end - start < 2 || tag.charAt(start) != '"' || tag.charAt(end - 1) != '"') {
            return null;
        }
        // AsciiBuffer.subSequence decodes the bytes and can reject a valid opaque tag.
        return start == 0 && end == tag.length() ? tag : new StringBuilder(end - start).append(tag, start, end);
    }

    private boolean canVary(HttpRequestMethod method, int status) {
        return !compressors.isEmpty() && (compressors.size() != 1 || compressors.get(0) != identityEncoder()) &&
                !INFORMATIONAL_1XX.contains(status) && status != NO_CONTENT.code() && status != RESET_CONTENT.code() &&
                !(CONNECT.equals(method) && SUCCESSFUL_2XX.contains(status));
    }

    @Nullable
    static <T> T matchAndRemoveEncoding(final List<T> supportedEncoders,
                                        final Function<T, CharSequence> messageEncodingFunc,
                                        final Iterator<? extends CharSequence> contentEncodingItr,
                                        final HttpHeaders headers) {
        // The order of headers is meaningful for decompression [1], the first header value must be supported or we
        // cannot decode.
        // [1] If one or more encodings have been applied to a representation, the
        //    sender that applied the encodings MUST generate a Content-Encoding
        //    header field that lists the content codings in the order in which
        //    they were applied
        // https://datatracker.ietf.org/doc/html/rfc7231#section-3.1.2.2
        if (supportedEncoders.isEmpty() || !contentEncodingItr.hasNext()) {
            return null;
        }
        final CharSequence encoding = contentEncodingItr.next();
        int jNonTrimmed;
        int i = 0;
        int j = CharSequences.indexOf(encoding, ',', 0);
        if (j < 0) {
            j = encoding.length();
        }

        if (j == 0) {
            return null;
        }

        jNonTrimmed = j;
        // Trim spaces from end.
        while (encoding.charAt(j - 1) == ' ') {
            if (--j == 0) {
                return null;
            }
        }

        // Trim spaces from beginning.
        while (encoding.charAt(i) == ' ') {
            if (++i == j) {
                return null;
            }
        }

        // If the accepted encoding is supported, use it.
        int x = 0;
        do {
            T supportedEncoding = supportedEncoders.get(x);
            CharSequence serverSupported = messageEncodingFunc.apply(supportedEncoding);
            // Use serverSupported.length() as we ignore qvalue prioritization for now.
            // All content-coding values are case-insensitive [1].
            // [1] https://datatracker.ietf.org/doc/html/rfc7231#section-3.1.2.1.
            if (regionMatches(encoding, true, i, serverSupported, 0, serverSupported.length())) {
                // We will be stripping the encoding, so remove the header.
                contentEncodingItr.remove();
                if (jNonTrimmed + 1 < encoding.length()) {
                    // Order of content-encodings must be preserved, so if the value is CSV add back the remainder of
                    // the unused value.
                    resetContentEncoding(headers, encoding.subSequence(jNonTrimmed + 1, encoding.length()));
                }

                return supportedEncoding;
            }
        } while (++x < supportedEncoders.size());

        return null;
    }

    private static void resetContentEncoding(HttpHeaders headers, CharSequence updatedValue) {
        List<CharSequence> valuesArray = new ArrayList<>(4);
        valuesArray.add(updatedValue);
        for (CharSequence value : headers.values(CONTENT_ENCODING)) {
            valuesArray.add(value);
        }
        headers.set(CONTENT_ENCODING, valuesArray);
    }
}
