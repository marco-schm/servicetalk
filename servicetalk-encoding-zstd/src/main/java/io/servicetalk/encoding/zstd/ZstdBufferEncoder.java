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

import io.servicetalk.buffer.api.Buffer;
import io.servicetalk.buffer.api.BufferAllocator;
import io.servicetalk.buffer.api.CompositeBuffer;
import io.servicetalk.concurrent.api.Publisher;
import io.servicetalk.concurrent.api.ScanLifetimeMapper;
import io.servicetalk.concurrent.api.ScanMapper.MappedTerminal;
import io.servicetalk.encoding.api.BufferEncodingException;
import io.servicetalk.encoding.api.internal.InitializableBufferEncoder;
import io.servicetalk.oio.api.PayloadWriter;
import io.servicetalk.serializer.api.Serializer;
import io.servicetalk.serializer.api.StreamingSerializer;

import com.github.luben.zstd.RecyclingBufferPool;
import com.github.luben.zstd.ZstdOutputStreamNoFinalizer;

import java.io.IOException;
import java.io.OutputStream;
import javax.annotation.Nullable;

import static io.servicetalk.buffer.api.CharSequences.newAsciiString;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

final class ZstdBufferEncoder implements InitializableBufferEncoder, Serializer<Buffer> {
    static final ZstdBufferEncoder INSTANCE = new ZstdBufferEncoder(
            output -> new ZstdOutputStreamNoFinalizer(output, RecyclingBufferPool.INSTANCE, 1));
    private static final CharSequence ZSTD = newAsciiString("zstd");

    private volatile boolean initialized;
    private final StreamFactory streamFactory;
    private final StreamingSerializer<Buffer> streamingEncoder = new StreamingSerializer<Buffer>() {
        @Override
        public Publisher<Buffer> serialize(Publisher<Buffer> source, BufferAllocator allocator) {
            return source.scanWithLifetimeMapper(() -> new Stream(allocator));
        }

        @Override
        public PayloadWriter<Buffer> serialize(PayloadWriter<Buffer> writer, BufferAllocator allocator) {
            // The default Publisher adapter cannot report a failed final write back to the caller of close().
            return new ZstdWriter(writer, allocator);
        }
    };

    ZstdBufferEncoder(StreamFactory streamFactory) {
        this.streamFactory = streamFactory;
    }

    @FunctionalInterface
    interface StreamFactory {
        ZstdOutputStreamNoFinalizer create(OutputStream output) throws IOException;
    }

    @Override
    public CharSequence encodingName() {
        return ZSTD;
    }

    @Override
    public void initialize() {
        if (!initialized) {
            try {
                // Initializing JNI before the transport can change Netty's direct memory handling on JDK 25.
                ZstdOutputStreamNoFinalizer.recommendedCOutSize();
                initialized = true;
            } catch (LinkageError | SecurityException e) {
                throw new IllegalStateException("Cannot load zstd-jni. Check platform support and native access.", e);
            }
        }
    }

    @Override
    public Serializer<Buffer> encoder() {
        initialize();
        return this;
    }

    @Override
    public StreamingSerializer<Buffer> streamingEncoder() {
        initialize();
        return streamingEncoder;
    }

    @Override
    public Buffer serialize(Buffer input, BufferAllocator allocator) {
        StreamBuffers output = new StreamBuffers(allocator, null);
        encode(input, output);
        return output.take();
    }

    @Override
    public void serialize(Buffer input, BufferAllocator allocator, Buffer output) {
        int start = output.writerIndex();
        try {
            encode(input, new StreamBuffers(allocator, output));
        } catch (RuntimeException | Error cause) {
            // A frame may span several writes. Never leave a truncated frame readable on failure.
            if (output.writerIndex() != start) {
                output.writerIndex(start);
            }
            throw cause;
        }
    }

    private void encode(Buffer input, StreamBuffers output) {
        int length = input.readableBytes();
        try (OutputStream stream = newStream(output)) {
            output.writeInput(input, length, stream);
        } catch (IOException | RuntimeException e) {
            throw new BufferEncodingException(e);
        }
        input.skipBytes(length);
    }

    private OutputStream newStream(StreamBuffers output) throws IOException {
        ZstdOutputStreamNoFinalizer stream = streamFactory.create(output);
        try {
            // A 512 KiB window keeps level 1 within the 8 MiB HTTP limit (RFC 9659, Section 3).
            return stream.setWindowLog(19);
        } catch (Throwable cause) {
            // Closing an unconfigured stream writes an empty frame. Discard it and preserve the setup failure.
            try (OutputStream ignored = stream) {
                output.discard();
                throw cause;
            }
        }
    }

    private static final class StreamBuffers extends OutputStream {
        private static final int MAX_COPY_SIZE = 8192;
        private final BufferAllocator allocator;
        private final boolean appendToDestination;
        @Nullable
        private Buffer buffer;
        private boolean discard;
        @Nullable
        private byte[] scratch;

        StreamBuffers(BufferAllocator allocator, @Nullable Buffer destination) {
            this.allocator = allocator;
            appendToDestination = destination != null;
            buffer = destination;
        }

        void writeInput(Buffer input, int length, OutputStream stream) throws IOException {
            int index = input.readerIndex();
            if (input.hasArray()) {
                stream.write(input.array(), input.arrayOffset() + index, length);
            } else if (length != 0) {
                // Reuse a bounded copy buffer for direct and composite inputs across this subscription.
                if (scratch == null) {
                    scratch = new byte[min(length, MAX_COPY_SIZE)];
                } else if (scratch.length < length && scratch.length < MAX_COPY_SIZE) {
                    scratch = new byte[min(MAX_COPY_SIZE, max(length, scratch.length * 2))];
                }
                while (length > 0) {
                    int n = min(length, scratch.length);
                    input.getBytes(index, scratch, 0, n);
                    stream.write(scratch, 0, n);
                    index += n;
                    length -= n;
                }
            }
        }

        @Override
        public void write(int b) {
            write(new byte[]{(byte) b}, 0, 1);
        }

        @Override
        public void write(byte[] bytes, int off, int len) {
            if (discard || len == 0) {
                return;
            }
            if (appendToDestination) {
                requireNonNull(buffer).writeBytes(bytes, off, len);
                return;
            }
            // zstd-jni reuses its output array. Copy only the compressed bytes before returning.
            Buffer chunk = allocator.newBuffer(len, false).writeBytes(bytes, off, len);
            if (buffer == null) {
                buffer = chunk;
            } else if (buffer instanceof CompositeBuffer) {
                ((CompositeBuffer) buffer).addBuffer(chunk);
            } else {
                buffer = allocator.newCompositeBuffer(Integer.MAX_VALUE).addBuffer(buffer).addBuffer(chunk);
            }
        }

        Buffer take() {
            Buffer result = requireNonNull(buffer);
            buffer = null;
            return result;
        }

        void discard() {
            buffer = null;
            scratch = null;
            discard = true;
        }
    }

    private final class ZstdWriter implements PayloadWriter<Buffer> {
        private final PayloadWriter<Buffer> target;
        private final Stream stream;
        private boolean closed;

        ZstdWriter(PayloadWriter<Buffer> target, BufferAllocator allocator) {
            this.target = requireNonNull(target);
            stream = new Stream(allocator);
        }

        @Override
        public void write(Buffer input) throws IOException {
            checkOpen();
            try {
                target.write(requireNonNull(stream.mapOnNext(input)));
            } catch (Throwable cause) {
                fail(cause);
                throw cause;
            }
        }

        @Override
        public void flush() throws IOException {
            checkOpen();
            try {
                target.flush();
            } catch (Throwable cause) {
                fail(cause);
                throw cause;
            }
        }

        private void checkOpen() throws IOException {
            if (closed) {
                throw new IOException("Writer is closed");
            }
        }

        @Override
        public void close() throws IOException {
            if (!closed) {
                closed = true;
                try {
                    stream.mapOnComplete();
                    target.write(stream.onNext());
                } catch (Throwable cause) {
                    fail(cause);
                    throw cause;
                }
                stream.afterFinally();
                target.close();
            }
        }

        @Override
        public void close(Throwable cause) throws IOException {
            if (!closed) {
                requireNonNull(cause);
                closed = true;
                abort(cause);
            }
        }

        private void fail(Throwable cause) {
            closed = true;
            try {
                abort(cause);
            } catch (Throwable cleanup) {
                if (cleanup != cause) {
                    cause.addSuppressed(cleanup);
                }
            }
        }

        private void abort(Throwable cause) throws IOException {
            try {
                stream.afterFinally();
            } catch (Throwable cleanup) {
                if (cleanup != cause) {
                    cause.addSuppressed(cleanup);
                }
            }
            target.close(cause);
        }
    }

    private final class Stream implements ScanLifetimeMapper<Buffer, Buffer>, MappedTerminal<Buffer> {
        private final StreamBuffers output;
        @Nullable
        private OutputStream stream;

        Stream(BufferAllocator allocator) {
            output = new StreamBuffers(allocator, null);
        }

        private OutputStream stream() throws IOException {
            // Create the native stream on the first non-empty item or on completion for an empty frame.
            if (stream == null) {
                stream = newStream(output);
            }
            return stream;
        }

        @Override
        @Nullable
        public Buffer mapOnNext(@Nullable Buffer input) {
            if (input == null || input.readableBytes() == 0) {
                return input;
            }
            try {
                OutputStream current = stream();
                int length = input.readableBytes();
                output.writeInput(input, length, current);
                current.flush();
                input.skipBytes(length);
                return output.take();
            } catch (IOException e) {
                throw new BufferEncodingException(e);
            }
        }

        @Override
        public MappedTerminal<Buffer> mapOnComplete() {
            closeStream();
            return this;
        }

        @Override
        @Nullable
        public MappedTerminal<Buffer> mapOnError(Throwable cause) {
            return null;
        }

        @Override
        public void afterFinally() {
            // Closing on cancellation or error must not allocate a buffer for the discarded footer.
            output.discard();
            if (stream != null) {
                closeStream();
            }
        }

        private void closeStream() {
            try {
                // Closing an empty stream produces a valid empty frame.
                stream().close();
            } catch (IOException e) {
                throw new BufferEncodingException(e);
            } finally {
                stream = null;
            }
        }

        @Override
        public Buffer onNext() {
            return output.take();
        }

        @Override
        public boolean onNextValid() {
            return true;
        }

        @Override
        @Nullable
        public Throwable terminal() {
            return null;
        }
    }
}
