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
package io.servicetalk.http.api;

import io.servicetalk.encoding.api.BufferEncoder;

import java.util.List;
import javax.annotation.Nullable;

import static io.servicetalk.buffer.api.CharSequences.contentEqualsIgnoreCase;
import static io.servicetalk.buffer.api.CharSequences.indexOf;
import static io.servicetalk.buffer.api.CharSequences.regionMatches;
import static io.servicetalk.encoding.api.Identity.identityEncoder;
import static io.servicetalk.http.api.HttpHeaderValues.GZIP;

final class AcceptEncoding {
    private static final String X_GZIP = "x-gzip";

    private AcceptEncoding() {
        // No instances.
    }

    /**
     * Select a response coding according to RFC 9110, section 12.5.3. An explicit identity preference
     * participates even when the server does not list an identity encoder. Explicit codings win ties with
     * the wildcard. Ties between explicit codings follow header order.
     * For repeated entries, an exclusion takes precedence, otherwise the highest weight wins.
     */
    @Nullable
    static BufferEncoder negotiate(CharSequence value, List<BufferEncoder> encoders) {
        final int count = encoders.size();
        BufferEncoder selected = null;
        BufferEncoder unlisted = null;
        int wildcard = -1;
        int highest = 0;
        int first = Integer.MAX_VALUE;
        // Score one coding at a time so repeated preferences need no per-request arrays.
        for (int i = 0; i <= count; ++i) {
            BufferEncoder candidate = i == count ? identityEncoder() : encoders.get(i);
            CharSequence name = candidate.encodingName();
            int score = -1;
            int position = Integer.MAX_VALUE;
            int next = 0;
            while (next < value.length()) {
                int end = indexOf(value, ',', next);
                if (end < 0) {
                    end = value.length();
                }
                int start = skipWhitespace(value, next, end);
                next = end + 1;
                if (start == end) {
                    continue;
                }
                // Wildcards are independent of the coding, so collect them only on the first pass.
                boolean star = i == 0 && value.charAt(start) == '*' && (start + 1 == end ||
                        isWhitespace(value.charAt(start + 1)) || value.charAt(start + 1) == ';');
                int length = star ? 1 : name.length();
                if (!star && (end - start < length || !regionMatches(value, true, start, name, 0, length))) {
                    length = gzipAliasLength(value, start, end, name);
                    if (length == 0) {
                        continue;
                    }
                }
                int parameter = skipWhitespace(value, start + length, end);
                if (parameter < end && value.charAt(parameter) != ';') {
                    continue;
                }
                int weight = parameter == end ? 1000 : weight(value, parameter + 1, end);
                if (star) {
                    wildcard = combine(wildcard, weight);
                } else {
                    // A later q=0 can still rule out an otherwise perfect match.
                    if (start == 0 && parameter == end && indexOf(value, ';', 0) < 0) {
                        return candidate;
                    }
                    int combined = combine(score, weight);
                    if (combined != score) {
                        score = combined;
                        position = start;
                    }
                }
            }
            // A maximum weight at the first position wins all ties once later exclusions have been checked.
            if (score == 1000 && position == 0) {
                return candidate;
            }
            if (score < 0 && i < count && unlisted == null) {
                unlisted = candidate;
            } else if (score > highest || (score > 0 && score == highest && position < first)) {
                selected = candidate;
                highest = score;
                first = position;
            }
        }
        return wildcard > highest && unlisted != null ? unlisted : selected;
    }

    // Some clients only recognize the spelling they advertised, even for equivalent gzip codings.
    static CharSequence responseCoding(CharSequence value, CharSequence name) {
        final CharSequence alias;
        if (contentEqualsIgnoreCase(name, GZIP)) {
            if (indexOf(value, '-', 0) < 0) {
                return name;
            }
            alias = X_GZIP;
        } else if (contentEqualsIgnoreCase(name, X_GZIP)) {
            alias = GZIP;
        } else {
            return name;
        }
        boolean foundAlias = false;
        int next = 0;
        while (next < value.length()) {
            int end = indexOf(value, ',', next);
            if (end < 0) {
                end = value.length();
            }
            int start = skipWhitespace(value, next, end);
            if (matchesCoding(value, start, end, name)) {
                return name;
            }
            foundAlias |= matchesCoding(value, start, end, alias);
            next = end + 1;
        }
        return foundAlias ? alias : name;
    }

    private static boolean matchesCoding(CharSequence value, int start, int end, CharSequence name) {
        if (end - start < name.length() || !regionMatches(value, true, start, name, 0, name.length())) {
            return false;
        }
        int parameter = skipWhitespace(value, start + name.length(), end);
        return parameter == end || value.charAt(parameter) == ';';
    }

    // RFC 9110, section 8.4.1.3 treats gzip and x-gzip as equivalent, including for exclusions.
    private static int gzipAliasLength(CharSequence value, int start, int end, CharSequence name) {
        char first = value.charAt(start);
        if ((first == 'x' || first == 'X') && name.length() == GZIP.length() && end - start >= X_GZIP.length() &&
                regionMatches(value, true, start, X_GZIP, 0, X_GZIP.length()) && contentEqualsIgnoreCase(name, GZIP)) {
            return X_GZIP.length();
        }
        if ((first == 'g' || first == 'G') && name.length() == X_GZIP.length() && end - start >= GZIP.length() &&
                regionMatches(value, true, start, GZIP, 0, GZIP.length()) && contentEqualsIgnoreCase(name, X_GZIP)) {
            return GZIP.length();
        }
        return 0;
    }

    private static int combine(int previous, int weight) {
        return previous == 0 || weight == 0 ? 0 : Math.max(previous, weight);
    }

    private static boolean isWhitespace(char c) {
        return c == ' ' || c == '\t';
    }

    private static int skipWhitespace(CharSequence value, int i, int end) {
        while (i < end && isWhitespace(value.charAt(i))) {
            ++i;
        }
        return i;
    }

    // Parse thousandths without substrings. A malformed weight also excludes the coding from wildcard matching.
    private static int weight(CharSequence value, int i, int end) {
        i = skipWhitespace(value, i, end);
        if (end - i < 3 || !regionMatches(value, true, i, "q=", 0, 2)) {
            return 0;
        }
        i += 2;
        char whole = value.charAt(i++);
        if (whole != '0' && whole != '1') {
            return 0;
        }
        int result = whole == '1' ? 1000 : 0;
        if (i < end && value.charAt(i) == '.') {
            ++i;
            for (int scale = 100; scale > 0 && i < end; scale /= 10) {
                char digit = value.charAt(i);
                if (digit < '0' || digit > '9') {
                    break;
                }
                result += (digit - '0') * scale;
                ++i;
            }
        }
        return result <= 1000 && skipWhitespace(value, i, end) == end ? result : 0;
    }
}
