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
import io.servicetalk.http.api.ContentEncodingHttpServiceFilter;

import com.github.luben.zstd.util.Native;
import org.junit.jupiter.api.Test;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.URL;
import java.net.URLClassLoader;

import static java.util.Collections.singletonList;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ZstdBufferEncodersTest {
    @Test
    void zstdDefaultReportsMissingNativeDependencyOnEveryCall() throws Exception {
        try (URLClassLoader loader = isolatedLoader(false)) {
            Method factory = loader.loadClass(ZstdBufferEncoders.class.getName()).getMethod("zstdDefault");
            for (int i = 0; i < 2; ++i) {
                InvocationTargetException failure = assertThrows(InvocationTargetException.class,
                        () -> factory.invoke(null));
                assertThat(failure.getCause(), instanceOf(IllegalStateException.class));
                assertThat(failure.getCause().getCause(), instanceOf(NoClassDefFoundError.class));
            }
        }
    }

    @Test
    void nativeLinkageFailureIsDeferredUntilFilterCreation() throws Exception {
        try (URLClassLoader loader = isolatedLoader(true)) {
            // Simulate a library without the required native symbols in this loader only.
            loader.loadClass(Native.class.getName()).getMethod("assumeLoaded").invoke(null);
            BufferEncoder encoder = (BufferEncoder) loader.loadClass(ZstdBufferEncoders.class.getName())
                    .getMethod("zstdDefault").invoke(null);
            assertThat(encoder.encodingName().toString(), is("zstd"));
            ContentEncodingHttpServiceFilter filter = new ContentEncodingHttpServiceFilter(singletonList(encoder));
            IllegalStateException failure = assertThrows(IllegalStateException.class,
                    () -> filter.create((ctx, req, factory) -> {
                        throw new AssertionError("Unexpected request");
                    }));
            assertThat(failure.getCause(), instanceOf(UnsatisfiedLinkError.class));
            assertThrows(IllegalStateException.class, encoder::encoder);
            assertThrows(IllegalStateException.class, encoder::streamingEncoder);
        }
    }

    private static URLClassLoader isolatedLoader(boolean includeJni) {
        URL module = ZstdBufferEncoders.class.getProtectionDomain().getCodeSource().getLocation();
        URL[] urls = includeJni ? new URL[]{module, Native.class.getProtectionDomain().getCodeSource().getLocation()} :
                new URL[]{module};
        return new URLClassLoader(urls, ZstdBufferEncodersTest.class.getClassLoader()) {
            @Override
            protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
                if (name.startsWith("io.servicetalk.encoding.zstd.") || name.startsWith("com.github.luben.zstd.")) {
                    Class<?> loaded = findLoadedClass(name);
                    return loaded == null ? findClass(name) : loaded;
                }
                return super.loadClass(name, resolve);
            }
        };
    }
}
