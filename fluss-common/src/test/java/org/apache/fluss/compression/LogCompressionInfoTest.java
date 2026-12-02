/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.compression;

import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.CorruptMessageException;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.metadata.LogFormat;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link LogCompressionInfo}. */
class LogCompressionInfoTest {

    @Test
    void testFromConfDefaultsPerLogFormat() {
        Configuration conf = new Configuration();
        // ARROW keeps its ZSTD default, COMPACTED and INDEXED are not compressed by default
        assertThat(LogCompressionInfo.fromConf(conf))
                .isEqualTo(new LogCompressionInfo(LogCompressionType.ZSTD, 3));
        conf.set(ConfigOptions.TABLE_LOG_FORMAT, LogFormat.COMPACTED);
        assertThat(LogCompressionInfo.fromConf(conf)).isEqualTo(LogCompressionInfo.NO_COMPRESSION);
        conf.set(ConfigOptions.TABLE_LOG_FORMAT, LogFormat.INDEXED);
        assertThat(LogCompressionInfo.fromConf(conf)).isEqualTo(LogCompressionInfo.NO_COMPRESSION);
    }

    @Test
    void testFromConf() {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.TABLE_LOG_FORMAT, LogFormat.COMPACTED);
        conf.set(ConfigOptions.TABLE_LOG_COMPRESSION_TYPE, LogCompressionType.ZSTD);
        assertThat(LogCompressionInfo.fromConf(conf))
                .isEqualTo(new LogCompressionInfo(LogCompressionType.ZSTD, 3));

        conf.set(ConfigOptions.TABLE_LOG_COMPRESSION_ZSTD_LEVEL, 9);
        assertThat(LogCompressionInfo.fromConf(conf))
                .isEqualTo(new LogCompressionInfo(LogCompressionType.ZSTD, 9));

        conf.set(ConfigOptions.TABLE_LOG_COMPRESSION_ZSTD_LEVEL, 23);
        assertThatThrownBy(() -> LogCompressionInfo.fromConf(conf))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Invalid ZSTD compression level: 23");

        // the level is only used by ZSTD
        conf.set(ConfigOptions.TABLE_LOG_COMPRESSION_TYPE, LogCompressionType.LZ4_FRAME);
        assertThat(LogCompressionInfo.fromConf(conf))
                .isEqualTo(new LogCompressionInfo(LogCompressionType.LZ4_FRAME, -1));
    }

    @Test
    @SuppressWarnings("deprecation")
    void testDeprecatedArrowOptions() {
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.TABLE_LOG_ARROW_COMPRESSION_TYPE, ArrowCompressionType.ZSTD);
        conf.set(ConfigOptions.TABLE_LOG_ARROW_COMPRESSION_ZSTD_LEVEL, 7);
        // the deprecated keys still configure ARROW tables
        assertThat(LogCompressionInfo.fromConf(conf))
                .isEqualTo(new LogCompressionInfo(LogCompressionType.ZSTD, 7));
        assertThat(ArrowCompressionInfo.fromConf(conf).toString()).isEqualTo("ZSTD-7");

        // the new keys win over the deprecated ones
        conf.set(ConfigOptions.TABLE_LOG_COMPRESSION_TYPE, LogCompressionType.LZ4_FRAME);
        assertThat(LogCompressionInfo.fromConf(conf))
                .isEqualTo(new LogCompressionInfo(LogCompressionType.LZ4_FRAME, -1));

        // the deprecated keys never compress a COMPACTED table
        Configuration compacted = new Configuration();
        compacted.set(ConfigOptions.TABLE_LOG_FORMAT, LogFormat.COMPACTED);
        compacted.set(ConfigOptions.TABLE_LOG_ARROW_COMPRESSION_TYPE, ArrowCompressionType.ZSTD);
        assertThat(LogCompressionInfo.fromConf(compacted))
                .isEqualTo(LogCompressionInfo.NO_COMPRESSION);
    }

    @Test
    @SuppressWarnings("deprecation")
    void testArrowCompressionTypeMapping() {
        for (LogCompressionType type : LogCompressionType.values()) {
            assertThat(LogCompressionType.fromArrowCompressionType(type.toArrowCompressionType()))
                    .isEqualTo(type);
        }
        assertThat(ArrowCompressionType.values()).hasSameSizeAs(LogCompressionType.values());
    }

    @ParameterizedTest
    @EnumSource(
            value = LogCompressionType.class,
            names = {"LZ4_FRAME", "ZSTD"})
    void testCompressAndDecompress(LogCompressionType type) throws IOException {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < 1000; i++) {
            sb.append("row-").append(i % 7).append(';');
        }
        byte[] raw = sb.toString().getBytes(StandardCharsets.UTF_8);
        LogCompressionInfo info =
                new LogCompressionInfo(type, type == LogCompressionType.ZSTD ? 3 : -1);

        // compress a slice of a larger array into the middle of another array
        byte[] padded = new byte[raw.length + 10];
        System.arraycopy(raw, 0, padded, 5, raw.length);
        byte[] out = new byte[raw.length + 8];
        int compressedLength = info.compress(padded, 5, raw.length, out, 8, raw.length);
        assertThat(compressedLength).isPositive().isLessThan(raw.length);

        // decompress as a stream from an offset in a heap segment
        assertThat(
                        readAll(
                                LogCompressionInfo.decompressStream(
                                        type, MemorySegment.wrap(out), 8, compressedLength)))
                .isEqualTo(raw);

        // decompress as a stream from an offset in an off-heap segment
        ByteBuffer direct = ByteBuffer.allocateDirect(out.length);
        direct.put(out).flip();
        assertThat(
                        readAll(
                                LogCompressionInfo.decompressStream(
                                        type,
                                        MemorySegment.wrapOffHeapMemory(direct),
                                        8,
                                        compressedLength)))
                .isEqualTo(raw);
    }

    @ParameterizedTest
    @EnumSource(
            value = LogCompressionType.class,
            names = {"LZ4_FRAME", "ZSTD"})
    void testDecompressInvalidFrame(LogCompressionType type) {
        byte[] garbage = new byte[64];
        new Random(7).nextBytes(garbage);
        assertThatThrownBy(
                        () ->
                                readAll(
                                        LogCompressionInfo.decompressStream(
                                                type, MemorySegment.wrap(garbage), 0, 64)))
                .isInstanceOfAny(CorruptMessageException.class, IOException.class);
    }

    private static byte[] readAll(InputStream in) throws IOException {
        try (InputStream stream = in) {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            byte[] buffer = new byte[100];
            int n;
            while ((n = stream.read(buffer)) >= 0) {
                out.write(buffer, 0, n);
            }
            return out.toByteArray();
        }
    }

    @ParameterizedTest
    @EnumSource(
            value = LogCompressionType.class,
            names = {"LZ4_FRAME", "ZSTD"})
    void testCompressIntoTooSmallOutput(LogCompressionType type) {
        byte[] raw = new byte[4096];
        new Random(42).nextBytes(raw);
        LogCompressionInfo info =
                new LogCompressionInfo(type, type == LogCompressionType.ZSTD ? 3 : -1);
        byte[] out = new byte[raw.length];
        // random bytes don't compress, so the output can't fit into fewer bytes than the input
        assertThat(info.compress(raw, 0, raw.length, out, 0, raw.length - 1)).isEqualTo(-1);
    }

    @Test
    void testIdRoundTrip() {
        for (LogCompressionType type : LogCompressionType.values()) {
            assertThat(LogCompressionType.fromId(type.id())).isEqualTo(type);
        }
        // three bits hold ids 0 to 7, ids 3 to 7 are reserved
        for (int id = 3; id < 8; id++) {
            int unknownId = id;
            assertThatThrownBy(() -> LogCompressionType.fromId(unknownId))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("Unknown log compression type id: " + unknownId);
        }
    }
}
