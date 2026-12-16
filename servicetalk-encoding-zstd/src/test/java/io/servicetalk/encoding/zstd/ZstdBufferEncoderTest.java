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
import io.servicetalk.concurrent.PublisherSource.Subscription;
import io.servicetalk.concurrent.api.Publisher;
import io.servicetalk.concurrent.api.TestPublisher;
import io.servicetalk.concurrent.api.TestSubscription;
import io.servicetalk.concurrent.test.internal.TestPublisherSubscriber;
import io.servicetalk.encoding.api.BufferEncoder;
import io.servicetalk.encoding.api.BufferEncodingException;
import io.servicetalk.oio.api.PayloadWriter;

import com.github.luben.zstd.Zstd;
import com.github.luben.zstd.ZstdIOException;
import com.github.luben.zstd.ZstdInputStreamNoFinalizer;
import com.github.luben.zstd.ZstdOutputStreamNoFinalizer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

import static io.servicetalk.buffer.api.Buffer.asInputStream;
import static io.servicetalk.buffer.netty.BufferAllocators.DEFAULT_ALLOCATOR;
import static io.servicetalk.concurrent.api.Publisher.defer;
import static io.servicetalk.concurrent.api.Publisher.from;
import static io.servicetalk.concurrent.api.SourceAdapters.toSource;
import static io.servicetalk.concurrent.internal.DeliberateException.DELIBERATE_EXCEPTION;
import static io.servicetalk.encoding.zstd.ZstdBufferEncoders.zstdDefault;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.sameInstance;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ZstdBufferEncoderTest {
    private static final BufferEncoder ENCODER = zstdDefault();

    @ParameterizedTest(name = "{displayName} [{index}] direct={0}")
    @ValueSource(booleans = {false, true})
    void aggregateHonorsIndicesAndAppendsToOutput(boolean direct) {
        byte[] data = new byte[16_385];
        ThreadLocalRandom.current().nextBytes(data);
        Buffer input = DEFAULT_ALLOCATOR.newBuffer(data.length + 1, direct).writeByte(1).writeBytes(data).skipBytes(1);
        Buffer output = DEFAULT_ALLOCATOR.newBuffer().writeByte(42);
        ENCODER.encoder().serialize(input, DEFAULT_ALLOCATOR, output);
        assertThat(input.readableBytes(), is(0));
        assertThat(output.readByte(), is((byte) 42));
        assertFrame(output, data);
    }

    @Test
    void aggregateFailureRestoresIndicesAndAllowsRetry() {
        byte[] data = new byte[512 * 1024];
        ThreadLocalRandom.current().nextBytes(data);
        Buffer input = DEFAULT_ALLOCATOR.newBuffer(data.length + 1, true).writeByte(0).writeBytes(data).skipBytes(1);
        Buffer destination = DEFAULT_ALLOCATOR.newBuffer(200_000, 200_000).writeByte(42);
        BufferEncodingException failure = assertThrows(BufferEncodingException.class,
                () -> ENCODER.encoder().serialize(input, DEFAULT_ALLOCATOR, destination));
        assertThat(failure.getCause(), instanceOf(IndexOutOfBoundsException.class));
        assertThat(destination.toByteArray(), equalTo(new byte[]{42}));
        assertThat(input.readerIndex(), is(1));
        assertFrame(ENCODER.encoder().serialize(input, DEFAULT_ALLOCATOR), data);
    }

    @Test
    void aggregateCloseFailureDoesNotPublishPartialFrame() {
        TestStreamFactory factory = new TestStreamFactory();
        factory.failClose = true;
        Buffer input = DEFAULT_ALLOCATOR.fromAscii("payload");
        Buffer destination = DEFAULT_ALLOCATOR.newBuffer().writeByte(42);
        BufferEncodingException error = assertThrows(BufferEncodingException.class,
                () -> new ZstdBufferEncoder(factory).serialize(input, DEFAULT_ALLOCATOR, destination));
        assertThat(error.getCause(), sameInstance(factory.closeFailure));
        assertThat(factory.closes, is(1));
        assertThat(input.readerIndex(), is(0));
        assertThat(destination.toByteArray(), equalTo(new byte[]{42}));
    }

    @Test
    void readsOnlyVisibleRegionOfArraySlicesAndCompositeBuffers() throws Exception {
        byte[] bytes = new byte[32_790];
        ThreadLocalRandom.current().nextBytes(bytes);
        Buffer array = DEFAULT_ALLOCATOR.wrap(bytes).slice(3, 10_000).skipBytes(7);
        Buffer composite = DEFAULT_ALLOCATOR.newCompositeBuffer()
                .addBuffer(DEFAULT_ALLOCATOR.newBuffer(4096, true).writeBytes(bytes, 10_003, 4096))
                .addBuffer(DEFAULT_ALLOCATOR.wrap(bytes, 14_099, bytes.length - 14_099));
        composite.writerIndex(composite.writerIndex() - 3);
        Buffer frame = DEFAULT_ALLOCATOR.newBuffer();
        for (Buffer part : encode(from(array, composite)).toFuture().get()) {
            frame.writeBytes(part);
        }
        assertFrame(frame, Arrays.copyOfRange(bytes, 10, bytes.length - 3));
        assertThat(array.readableBytes(), is(0));
        assertThat(composite.readableBytes(), is(0));
    }

    @Test
    void growingDirectChunksPreserveBoundariesAcrossFlushes() throws Exception {
        byte[] data = new byte[32_768];
        ThreadLocalRandom.current().nextBytes(data);
        Buffer input = DEFAULT_ALLOCATOR.newBuffer(data.length, true).writeBytes(data);
        Publisher<Buffer> chunks = from(input.readSlice(4), input.readSlice(5), input.readSlice(8193), input);
        Buffer result = DEFAULT_ALLOCATOR.newBuffer();
        for (Buffer part : encode(chunks).toFuture().get()) {
            result.writeBytes(part);
        }
        assertFrame(result, data);
    }

    @Test
    void compressibleInputOnlyReservesSpaceForCompressedBytes() throws Exception {
        byte[] data = new byte[64 * 1024];
        Buffer compressed = ENCODER.encoder().serialize(DEFAULT_ALLOCATOR.wrap(data), DEFAULT_ALLOCATOR);
        assertThat(compressed.capacity(), is(compressed.readableBytes()));
        assertFrame(compressed, data);

        Buffer frame = DEFAULT_ALLOCATOR.newBuffer();
        for (Buffer part : encode(from(DEFAULT_ALLOCATOR.wrap(data))).toFuture().get()) {
            assertThat(part.capacity(), is(part.readableBytes()));
            frame.writeBytes(part);
        }
        assertFrame(frame, data);
    }

    @Test
    void multipleWritesPreserveDataAcrossScratchBufferReuse() throws Exception {
        byte[] data = new byte[512 * 1024];
        ThreadLocalRandom.current().nextBytes(data);
        Buffer compressed = ENCODER.encoder().serialize(DEFAULT_ALLOCATOR.wrap(data), DEFAULT_ALLOCATOR);
        Buffer frame = DEFAULT_ALLOCATOR.newBuffer();
        for (Buffer part : encode(from(DEFAULT_ALLOCATOR.wrap(data))).toFuture().get()) {
            frame.writeBytes(part);
        }
        assertFrame(compressed, data);
        assertFrame(frame, data);
    }

    @Test
    void emptyInputProducesValidFrames() throws Exception {
        assertFrame(ENCODER.encoder().serialize(DEFAULT_ALLOCATOR.newBuffer(), DEFAULT_ALLOCATOR), new byte[0]);
        assertFrame(encode(Publisher.empty()).firstOrError().toFuture().get(), new byte[0]);
    }

    @Test
    void eachSubscriptionProducesOneIndependentFrame() throws Exception {
        Publisher<Buffer> encoded = encode(defer(() -> from(DEFAULT_ALLOCATOR.fromAscii("first"),
                DEFAULT_ALLOCATOR.newBuffer(), DEFAULT_ALLOCATOR.fromAscii("second").asReadOnly())));
        for (int i = 0; i < 2; ++i) {
            Buffer result = DEFAULT_ALLOCATOR.newBuffer();
            for (Buffer buffer : encoded.toFuture().get()) {
                result.writeBytes(buffer);
            }
            assertFrame(result, "firstsecond".getBytes(US_ASCII));
        }
    }

    @Test
    void interleavedSubscriptionsKeepTheirFramesIndependent() {
        TestPublisher<Buffer> first = new TestPublisher<>();
        TestPublisher<Buffer> second = new TestPublisher<>();
        TestPublisherSubscriber<Buffer> a = new TestPublisherSubscriber<>();
        TestPublisherSubscriber<Buffer> b = new TestPublisherSubscriber<>();
        toSource(encode(first)).subscribe(a);
        toSource(encode(second)).subscribe(b);
        a.awaitSubscription().request(3);
        b.awaitSubscription().request(3);
        first.onNext(DEFAULT_ALLOCATOR.newBuffer(4, true).writeInt(1));
        second.onNext(DEFAULT_ALLOCATOR.newBuffer(4, true).writeInt(2));
        first.onNext(DEFAULT_ALLOCATOR.newBuffer(4, true).writeInt(3));
        first.onComplete();
        second.onNext(DEFAULT_ALLOCATOR.newBuffer(4, true).writeInt(4));
        second.onComplete();
        assertFrame(join(a), DEFAULT_ALLOCATOR.newBuffer().writeInt(1).writeInt(3).toByteArray());
        assertFrame(join(b), DEFAULT_ALLOCATOR.newBuffer().writeInt(2).writeInt(4).toByteArray());
        a.awaitOnComplete();
        b.awaitOnComplete();
    }

    private static Buffer join(TestPublisherSubscriber<Buffer> subscriber) {
        List<Buffer> parts = subscriber.pollAllOnNext();
        assertThat(parts, hasSize(3));
        Buffer frame = DEFAULT_ALLOCATOR.newBuffer();
        for (Buffer part : parts) {
            frame.writeBytes(part);
        }
        return frame;
    }

    @Test
    void flushesBeforeCompletionAndRespectsDemandForFooter() throws IOException {
        TestPublisher<Buffer> source = new TestPublisher<>();
        TestPublisherSubscriber<Buffer> subscriber = new TestPublisherSubscriber<>();
        toSource(encode(source)).subscribe(subscriber);
        Subscription subscription = subscriber.awaitSubscription();
        subscription.request(1);
        source.onNext(DEFAULT_ALLOCATOR.fromAscii("x"));
        Buffer first = takeOnlyBuffer(subscriber);
        try (ZstdInputStreamNoFinalizer decoder = new ZstdInputStreamNoFinalizer(asInputStream(first.duplicate()))) {
            assertThat(decoder.read(), is((int) 'x'));
        }
        source.onComplete();
        assertThat(subscriber.pollAllOnNext(), is(empty()));
        subscription.request(1);
        Buffer footer = takeOnlyBuffer(subscriber);
        subscriber.awaitOnComplete();
        assertFrame(DEFAULT_ALLOCATOR.newBuffer().writeBytes(first).writeBytes(footer), new byte[]{'x'});
    }

    @ParameterizedTest(name = "{displayName} [{index}] cancel={0}")
    @ValueSource(booleans = {true, false})
    void abortDoesNotAppendFooterToPublishedBuffer(boolean cancel) {
        TestStreamFactory factory = new TestStreamFactory();
        TestPublisher<Buffer> source = new TestPublisher.Builder<Buffer>().disableAutoOnSubscribe().build();
        TestSubscription upstream = new TestSubscription();
        TestPublisherSubscriber<Buffer> subscriber = new TestPublisherSubscriber<>();
        toSource(factory.encode(source)).subscribe(subscriber);
        source.onSubscribe(upstream);
        Subscription subscription = subscriber.awaitSubscription();
        subscription.request(2);
        source.onNext(DEFAULT_ALLOCATOR.fromAscii("partial"));
        Buffer published = takeOnlyBuffer(subscriber);
        byte[] before = published.toByteArray(true);
        if (cancel) {
            subscription.cancel();
            assertThat(upstream.isCancelled(), is(true));
        } else {
            IOException cause = new IOException();
            source.onError(cause);
            assertThat(subscriber.awaitOnError(), sameInstance(cause));
        }
        assertThat(subscriber.pollAllOnNext(), is(empty()));
        assertThat(published.toByteArray(), equalTo(before));
        assertThat(factory.closes, is(1));
    }

    @Test
    void failureBeforeFirstBufferPropagatesWithoutEmittingAFrame() {
        IOException cause = new IOException();
        TestPublisherSubscriber<Buffer> subscriber = new TestPublisherSubscriber<>();
        toSource(encode(Publisher.failed(cause))).subscribe(subscriber);
        assertThat(subscriber.awaitOnError(), sameInstance(cause));
        assertThat(subscriber.pollAllOnNext(), is(empty()));
    }

    @Test
    void largeFrameCanBeDecodedWithHttpWindowLimit() throws IOException {
        Buffer compressed = DEFAULT_ALLOCATOR.newBuffer();
        int size = (8 << 20) + 1;
        ENCODER.encoder().serialize(DEFAULT_ALLOCATOR.wrap(new byte[size]), DEFAULT_ALLOCATOR, compressed);
        try (ZstdInputStreamNoFinalizer decoder =
                     new ZstdInputStreamNoFinalizer(asInputStream(compressed))) {
            decoder.setLongMax(23);
            byte[] bytes = new byte[8192];
            int total = 0;
            int n;
            while ((n = decoder.read(bytes)) != -1) {
                total += n;
            }
            assertThat(total, is(size));
        }
    }

    @ParameterizedTest(name = "{displayName} [{index}] capacity={0} failClose={1}")
    @CsvSource({"1, false", "64, false", "64, true"})
    void setupFailurePreservesCauseAndLeavesDestinationUntouched(int capacity, boolean failClose) {
        TestStreamFactory factory = new TestStreamFactory();
        factory.failSetup = true;
        factory.failClose = failClose;
        Buffer input = DEFAULT_ALLOCATOR.fromAscii("payload");
        Buffer destination = DEFAULT_ALLOCATOR.newBuffer(capacity, capacity).writeByte(42);
        BufferEncodingException error = assertThrows(BufferEncodingException.class,
                () -> new ZstdBufferEncoder(factory).serialize(input, DEFAULT_ALLOCATOR, destination));
        assertThat(error.getCause(), instanceOf(ZstdIOException.class));
        Throwable[] suppressed = error.getCause().getSuppressed();
        if (failClose) {
            assertThat(suppressed, equalTo(new Throwable[]{factory.closeFailure}));
        } else {
            assertThat(suppressed.length, is(0));
        }
        assertThat(factory.closes, is(1));
        assertThat(input.readerIndex(), is(0));
        assertThat(destination.toByteArray(), equalTo(new byte[]{42}));
    }

    @Test
    void emptyStreamSetupFailureClosesOnceWithoutEmittingAFrame() {
        TestStreamFactory factory = new TestStreamFactory();
        factory.failSetup = true;
        TestPublisherSubscriber<Buffer> subscriber = new TestPublisherSubscriber<>();
        toSource(factory.encode(Publisher.empty())).subscribe(subscriber);
        subscriber.awaitSubscription().request(1);
        Throwable error = subscriber.awaitOnError();
        assertThat(error, instanceOf(BufferEncodingException.class));
        assertThat(error.getCause(), instanceOf(ZstdIOException.class));
        assertThat(subscriber.pollAllOnNext(), is(empty()));
        assertThat(factory.closes, is(1));
    }

    @ParameterizedTest(name = "{displayName} [{index}] failFlush={0}")
    @ValueSource(booleans = {true, false})
    void streamingFailureClosesOnceAndDoesNotEmitPartialOutput(boolean failFlush) {
        TestStreamFactory factory = new TestStreamFactory();
        factory.failFlush = failFlush;
        factory.failClose = !failFlush;
        TestPublisherSubscriber<Buffer> subscriber = new TestPublisherSubscriber<>();
        Buffer input = DEFAULT_ALLOCATOR.fromAscii("data");
        toSource(factory.encode(from(input))).subscribe(subscriber);
        subscriber.awaitSubscription().request(2);
        if (!failFlush) {
            assertThat(takeOnlyBuffer(subscriber).readableBytes(), greaterThan(0));
        }
        Throwable error = subscriber.awaitOnError();
        assertThat(error, instanceOf(BufferEncodingException.class));
        assertThat(error.getCause(), sameInstance(failFlush ? factory.flushFailure : factory.closeFailure));
        assertThat(input.readableBytes(), is(failFlush ? 4 : 0));
        assertThat(subscriber.pollAllOnNext(), is(empty()));
        assertThat(factory.closes, is(1));
    }

    @Test
    void cancelBeforeFirstItemDoesNotCreateStream() {
        TestStreamFactory factory = new TestStreamFactory();
        TestPublisherSubscriber<Buffer> subscriber = new TestPublisherSubscriber<>();
        toSource(factory.encode(Publisher.never())).subscribe(subscriber);
        Subscription subscription = subscriber.awaitSubscription();
        subscription.request(1);
        subscription.cancel();
        assertThat(factory.opens, is(0));
    }

    @Test
    void cancelDuringFlushDefersCloseUntilFlushReturns() {
        TestStreamFactory factory = new TestStreamFactory();
        TestPublisher<Buffer> source = new TestPublisher<>();
        TestPublisherSubscriber<Buffer> subscriber = new TestPublisherSubscriber<>();
        toSource(factory.encode(source)).subscribe(subscriber);
        Subscription subscription = subscriber.awaitSubscription();
        subscription.request(1);
        AtomicInteger closesDuringFlush = new AtomicInteger(-1);
        factory.duringFlush = () -> {
            subscription.cancel();
            closesDuringFlush.set(factory.closes);
        };
        source.onNext(DEFAULT_ALLOCATOR.fromAscii("data"));
        assertThat(closesDuringFlush.get(), is(0));
        assertThat(factory.closes, is(1));
    }

    @Test
    void downstreamFailureClosesStreamAndPreservesCause() {
        TestStreamFactory factory = new TestStreamFactory();
        Publisher<Buffer> encoded = factory.encode(from(DEFAULT_ALLOCATOR.fromAscii("data")));
        ExecutionException failure = assertThrows(ExecutionException.class, () -> encoded.map(item -> {
            throw DELIBERATE_EXCEPTION;
        }).toFuture().get());
        assertThat(failure.getCause(), sameInstance(DELIBERATE_EXCEPTION));
        assertThat(factory.closes, is(1));
    }

    @Test
    void cancelWithPendingFooterDoesNotCloseTwice() {
        TestStreamFactory factory = new TestStreamFactory();
        TestPublisher<Buffer> source = new TestPublisher<>();
        TestPublisherSubscriber<Buffer> subscriber = new TestPublisherSubscriber<>();
        toSource(factory.encode(source)).subscribe(subscriber);
        Subscription subscription = subscriber.awaitSubscription();
        subscription.request(1);
        source.onNext(DEFAULT_ALLOCATOR.fromAscii("data"));
        assertThat(subscriber.pollAllOnNext(), hasSize(1));
        source.onComplete();
        assertThat(factory.closes, is(1));
        subscription.cancel();
        assertThat(factory.closes, is(1));
        assertThat(subscriber.pollAllOnNext(), is(empty()));
    }

    @ParameterizedTest(name = "{displayName} [{index}] empty={0}")
    @ValueSource(booleans = {true, false})
    void writerProducesOneFrameAndClosesOnce(boolean empty) throws IOException {
        RecordingWriter target = new RecordingWriter();
        PayloadWriter<Buffer> writer = ENCODER.streamingEncoder().serialize(target, DEFAULT_ALLOCATOR);
        if (!empty) {
            writer.write(DEFAULT_ALLOCATOR.fromAscii("a"));
            writer.flush();
            assertThat(target.flushes, is(1));
            assertThat(target.output.readableBytes(), greaterThan(0));
            writer.write(DEFAULT_ALLOCATOR.fromAscii("bc"));
        }
        writer.close();
        writer.close();
        writer.close(DELIBERATE_EXCEPTION);
        assertThrows(IOException.class, () -> writer.write(DEFAULT_ALLOCATOR.fromAscii("d")));
        assertThrows(IOException.class, writer::flush);
        assertThat(target.closes, is(1));
        assertThat(target.failures, is(empty()));
        assertFrame(target.output, (empty ? "" : "abc").getBytes(US_ASCII));
    }

    @ParameterizedTest(name = "{displayName} [{index}] empty={0}")
    @ValueSource(booleans = {true, false})
    void writerPropagatesRejectedFinalWrite(boolean empty) throws IOException {
        RecordingWriter target = new RecordingWriter();
        PayloadWriter<Buffer> writer = ENCODER.streamingEncoder().serialize(target, DEFAULT_ALLOCATOR);
        if (!empty) {
            writer.write(DEFAULT_ALLOCATOR.fromAscii("abc"));
        }
        target.rejectWrite = true;
        IOException failure = assertThrows(IOException.class, writer::close);
        assertThat(failure, sameInstance(target.failure));
        writer.close();
        target.assertFailedOnce(failure);
    }

    @Test
    void writerPropagatesEmptyFrameSetupFailure() throws IOException {
        TestStreamFactory factory = new TestStreamFactory();
        factory.failSetup = true;
        RecordingWriter target = new RecordingWriter();
        PayloadWriter<Buffer> writer = new ZstdBufferEncoder(factory).streamingEncoder()
                .serialize(target, DEFAULT_ALLOCATOR);
        BufferEncodingException failure = assertThrows(BufferEncodingException.class, writer::close);
        assertThat(failure.getCause(), instanceOf(ZstdIOException.class));
        writer.close();
        assertThat(factory.closes, is(1));
        assertThat(target.output.readableBytes(), is(0));
        target.assertFailedOnce(failure);
    }

    @Test
    void writerAbortsWithoutFooter() throws IOException {
        TestStreamFactory factory = new TestStreamFactory();
        RecordingWriter target = new RecordingWriter();
        PayloadWriter<Buffer> writer = new ZstdBufferEncoder(factory).streamingEncoder()
                .serialize(target, DEFAULT_ALLOCATOR);
        writer.write(DEFAULT_ALLOCATOR.fromAscii("abc"));
        int length = target.output.readableBytes();
        writer.close(DELIBERATE_EXCEPTION);
        writer.close();
        assertThat(target.output.readableBytes(), is(length));
        assertThat(factory.closes, is(1));
        target.assertFailedOnce(DELIBERATE_EXCEPTION);
    }

    @ParameterizedTest(name = "{displayName} [{index}] flush={0}")
    @ValueSource(booleans = {true, false})
    void writerPreservesPrimaryFailureDuringCleanup(boolean flush) throws IOException {
        TestStreamFactory factory = new TestStreamFactory();
        factory.failClose = true;
        RecordingWriter target = new RecordingWriter();
        target.rejectClose = true;
        PayloadWriter<Buffer> writer = new ZstdBufferEncoder(factory).streamingEncoder()
                .serialize(target, DEFAULT_ALLOCATOR);
        target.rejectWrite = !flush;
        target.rejectFlush = flush;
        Buffer input = DEFAULT_ALLOCATOR.fromAscii("abc");
        IOException failure = assertThrows(IOException.class, () -> {
            writer.write(input);
            writer.flush();
        });
        assertThat(failure, sameInstance(target.failure));
        Throwable[] suppressed = failure.getSuppressed();
        assertThat(suppressed.length, is(2));
        assertThat(suppressed[0].getCause(), sameInstance(factory.closeFailure));
        assertThat(suppressed[1], sameInstance(target.closeFailure));
        writer.close();
        assertThat(factory.closes, is(1));
        target.assertFailedOnce(failure);
    }

    @Test
    void writerDoesNotRetryFailedClose() throws IOException {
        RecordingWriter target = new RecordingWriter();
        target.rejectClose = true;
        PayloadWriter<Buffer> writer = ENCODER.streamingEncoder().serialize(target, DEFAULT_ALLOCATOR);
        assertThat(assertThrows(IOException.class, writer::close), sameInstance(target.closeFailure));
        writer.close();
        assertThat(target.closes, is(1));
        assertThat(target.failures, is(empty()));
    }

    private static final class RecordingWriter implements PayloadWriter<Buffer> {
        final Buffer output = DEFAULT_ALLOCATOR.newBuffer();
        final IOException failure = new IOException();
        final IOException closeFailure = new IOException();
        boolean rejectWrite;
        boolean rejectFlush;
        boolean rejectClose;
        int flushes;
        int closes;
        final List<Throwable> failures = new ArrayList<>();

        @Override
        public void write(Buffer data) throws IOException {
            if (rejectWrite) {
                throw failure;
            }
            output.writeBytes(data);
        }

        @Override
        public void flush() throws IOException {
            ++flushes;
            if (rejectFlush) {
                throw failure;
            }
        }

        @Override
        public void close() throws IOException {
            ++closes;
            if (rejectClose) {
                throw closeFailure;
            }
        }

        @Override
        public void close(Throwable cause) throws IOException {
            failures.add(cause);
            if (rejectClose) {
                throw closeFailure;
            }
        }

        void assertFailedOnce(Throwable expected) {
            assertThat(failures, hasSize(1));
            assertThat(failures.get(0), sameInstance(expected));
            assertThat(closes, is(0));
        }
    }

    private static final class TestStreamFactory implements ZstdBufferEncoder.StreamFactory {
        final IOException flushFailure = new IOException();
        final IOException closeFailure = new IOException();
        boolean failSetup;
        boolean failFlush;
        boolean failClose;
        int opens;
        int closes;
        Runnable duringFlush = () -> { };

        Publisher<Buffer> encode(Publisher<Buffer> source) {
            return new ZstdBufferEncoder(this).streamingEncoder().serialize(source, DEFAULT_ALLOCATOR);
        }

        @Override
        public ZstdOutputStreamNoFinalizer create(OutputStream output) throws IOException {
            ++opens;
            return new ZstdOutputStreamNoFinalizer(output, 1) {
                @Override
                public ZstdOutputStreamNoFinalizer setWindowLog(int windowLog) throws IOException {
                    // Ask the native library to reject an invalid window size.
                    return super.setWindowLog(failSetup ? -1 : windowLog);
                }

                @Override
                public void flush() throws IOException {
                    duringFlush.run();
                    super.flush();
                    if (failFlush) {
                        throw flushFailure;
                    }
                }

                @Override
                public void close() throws IOException {
                    ++closes;
                    super.close();
                    if (failClose) {
                        throw closeFailure;
                    }
                }
            };
        }
    }

    private static Publisher<Buffer> encode(Publisher<Buffer> source) {
        return ENCODER.streamingEncoder().serialize(source, DEFAULT_ALLOCATOR);
    }

    private static Buffer takeOnlyBuffer(TestPublisherSubscriber<Buffer> subscriber) {
        List<Buffer> buffers = subscriber.pollAllOnNext();
        assertThat(buffers, hasSize(1));
        return buffers.get(0);
    }

    private static void assertFrame(Buffer buffer, byte[] original) {
        byte[] encoded = buffer.toByteArray();
        assertThat(Zstd.findFrameCompressedSize(encoded), is((long) encoded.length));
        assertThat(Zstd.decompress(encoded, original.length), equalTo(original));
    }
}
