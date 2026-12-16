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

import io.servicetalk.encoding.api.BufferEncoder;

/**
 * Zstandard encoders for the <a href="https://www.rfc-editor.org/rfc/rfc9659">zstd HTTP content coding</a>.
 * The optional {@code io.servicetalk:servicetalk-encoding-zstd} module requires a platform supported by
 * {@code zstd-jni} and permission to load its native library.
 * <p>
 * To offer Zstandard compression for HTTP responses, add the following filter to the server builder.
 * <pre>{@code
 * builder.appendServiceFilter(new ContentEncodingHttpServiceFilter(
 *         Collections.singletonList(ZstdBufferEncoders.zstdDefault())));
 * }</pre>
 * The filter negotiates the response encoding using the request's {@code Accept-Encoding} header.
 * Adding this module alone does not enable compression or install a request decoder.
 */
public final class ZstdBufferEncoders {
    private ZstdBufferEncoders() {
        // No instances.
    }

    /**
     * Returns a reusable Zstandard encoder at compression level 1 with a 512 KiB window.
     * Each successful serialization or completed subscription produces a single frame. Streaming
     * compression flushes after each non-empty input buffer and emits the final bytes on completion.
     * Each active stream needs a native compression context and about 128 KiB of pooled heap storage.
     * <p>
     * Creating the encoder does not load native code. The HTTP service filter initializes it when building the
     * service chain. For standalone use, the first call to {@link BufferEncoder#encoder()} or
     * {@link BufferEncoder#streamingEncoder()} loads the native library and throws {@link IllegalStateException}
     * if it cannot be loaded. Obtain the serializer during setup to avoid loading it on an I/O thread.
     * @return the default Zstandard encoder.
     * @throws IllegalStateException if the Zstandard Java dependency is missing.
     */
    public static BufferEncoder zstdDefault() {
        try {
            return ZstdBufferEncoder.INSTANCE;
        } catch (LinkageError e) {
            throw new IllegalStateException("Unable to resolve zstd-jni. Check the runtime classpath.", e);
        }
    }
}
