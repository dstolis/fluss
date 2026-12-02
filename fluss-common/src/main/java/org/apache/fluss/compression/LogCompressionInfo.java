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

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.exception.CorruptMessageException;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.metadata.LogFormat;

import com.github.luben.zstd.RecyclingBufferPool;
import com.github.luben.zstd.Zstd;
import com.github.luben.zstd.ZstdException;
import com.github.luben.zstd.ZstdInputStreamNoFinalizer;

import java.io.BufferedInputStream;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.Objects;

/**
 * Compression codec and level of the log record batches of a table, for every log format.
 *
 * <p>COMPACTED batches compress their whole records data with {@link #compress} and are read back
 * as a stream with {@link #decompressStream}. ARROW batches compress each buffer of the Arrow IPC
 * body, see {@link #toArrowCompressionInfo()}.
 */
@Internal
public class LogCompressionInfo {

    /** Batches are not compressed. */
    public static final LogCompressionInfo NO_COMPRESSION =
            new LogCompressionInfo(LogCompressionType.NONE, -1);

    /** Size of the buffer between a ZSTD decompression stream and the record reader. */
    private static final int DECOMPRESSION_BUFFER_SIZE = 16 * 1024;

    private final LogCompressionType compressionType;
    private final int compressionLevel;

    /**
     * Creates a compression info.
     *
     * @param compressionType the compression codec
     * @param compressionLevel the compression level, or -1 if the codec has no level
     */
    public LogCompressionInfo(LogCompressionType compressionType, int compressionLevel) {
        this.compressionType = compressionType;
        this.compressionLevel = compressionLevel;
    }

    /** Returns the compression codec. */
    public LogCompressionType getCompressionType() {
        return compressionType;
    }

    /** Returns the compression level, or -1 if the compression type has no level. */
    public int getCompressionLevel() {
        return compressionLevel;
    }

    /**
     * Creates the compression info of the log of a table from the table configuration.
     *
     * <p>{@link ConfigOptions#TABLE_LOG_COMPRESSION_TYPE} has no default, it falls back to the
     * deprecated {@link ConfigOptions#TABLE_LOG_ARROW_COMPRESSION_TYPE} (default {@code ZSTD}) for
     * ARROW tables and to {@link LogCompressionType#NONE} for the other log formats. The deprecated
     * Arrow keys are ignored for the other log formats, so setting them never compresses a
     * COMPACTED table.
     */
    @SuppressWarnings("deprecation")
    public static LogCompressionInfo fromConf(Configuration conf) {
        return fromConf(conf, conf.get(ConfigOptions.TABLE_LOG_FORMAT));
    }

    /** Returns the compression of the log batches of a table that are written in the format. */
    @SuppressWarnings("deprecation")
    static LogCompressionInfo fromConf(Configuration conf, LogFormat logFormat) {
        boolean arrow = logFormat == LogFormat.ARROW;
        LogCompressionType compressionType =
                conf.getOptional(ConfigOptions.TABLE_LOG_COMPRESSION_TYPE)
                        .orElseGet(
                                () ->
                                        arrow
                                                ? LogCompressionType.fromArrowCompressionType(
                                                        conf.get(
                                                                ConfigOptions
                                                                        .TABLE_LOG_ARROW_COMPRESSION_TYPE))
                                                : LogCompressionType.NONE);
        if (compressionType != LogCompressionType.ZSTD) {
            return new LogCompressionInfo(compressionType, -1);
        }
        int compressionLevel =
                conf.getOptional(ConfigOptions.TABLE_LOG_COMPRESSION_ZSTD_LEVEL)
                        .orElseGet(
                                () ->
                                        arrow
                                                ? conf.get(
                                                        ConfigOptions
                                                                .TABLE_LOG_ARROW_COMPRESSION_ZSTD_LEVEL)
                                                : conf.get(
                                                        ConfigOptions
                                                                .TABLE_LOG_COMPRESSION_ZSTD_LEVEL));
        if (compressionLevel < 1 || compressionLevel > 22) {
            throw new IllegalArgumentException(
                    "Invalid ZSTD compression level: "
                            + compressionLevel
                            + ". Expected a value between 1 and 22.");
        }
        return new LogCompressionInfo(compressionType, compressionLevel);
    }

    /** Returns the same codec and level for the buffers of ARROW batches. */
    @SuppressWarnings("deprecation")
    public ArrowCompressionInfo toArrowCompressionInfo() {
        return new ArrowCompressionInfo(compressionType.toArrowCompressionType(), compressionLevel);
    }

    /**
     * Compresses {@code length} bytes of {@code src} starting at {@code srcOffset} into {@code dst}
     * starting at {@code dstOffset}, writing at most {@code maxLength} bytes.
     *
     * @return the number of compressed bytes, or -1 if they don't fit into {@code maxLength} bytes
     */
    public int compress(
            byte[] src, int srcOffset, int length, byte[] dst, int dstOffset, int maxLength) {
        switch (compressionType) {
            case ZSTD:
                try {
                    return (int)
                            Zstd.compressByteArray(
                                    dst,
                                    dstOffset,
                                    maxLength,
                                    src,
                                    srcOffset,
                                    length,
                                    compressionLevel);
                } catch (ZstdException e) {
                    if (e.getErrorCode() == Zstd.errDstSizeTooSmall()) {
                        return -1;
                    }
                    throw e;
                }
            case LZ4_FRAME:
                BoundedOutputStream out = new BoundedOutputStream(dst, dstOffset, maxLength);
                try {
                    FlussLZ4BlockOutputStream lz4 = new FlussLZ4BlockOutputStream(out);
                    lz4.write(src, srcOffset, length);
                    lz4.close();
                    return out.written;
                } catch (OutputFullException e) {
                    return -1;
                } catch (IOException e) {
                    throw new UncheckedIOException("LZ4 compression failed", e);
                }
            default:
                throw new IllegalArgumentException(
                        "Unsupported compression type: " + compressionType);
        }
    }

    /**
     * Returns a stream of the decompressed bytes of the frame in {@code length} bytes of {@code
     * segment} starting at {@code offset}. Records are read from the stream one at a time, so no
     * buffer is allocated for the whole uncompressed batch.
     *
     * @throws CorruptMessageException if the type is {@link LogCompressionType#NONE} or the frame
     *     header is invalid
     */
    public static InputStream decompressStream(
            LogCompressionType type, MemorySegment segment, int offset, int length) {
        ByteBuffer src = segment.wrap(offset, length);
        try {
            switch (type) {
                case ZSTD:
                    InputStream in =
                            src.hasArray()
                                    ? new ByteArrayInputStream(
                                            src.array(), src.arrayOffset() + src.position(), length)
                                    : new ByteBufferInputStream(src);
                    // Records are read with two small reads each. Without a buffer every read
                    // is a native call, which makes reading a batch several times slower.
                    return new BufferedInputStream(
                            new ZstdInputStreamNoFinalizer(in, RecyclingBufferPool.INSTANCE),
                            DECOMPRESSION_BUFFER_SIZE);
                case LZ4_FRAME:
                    return new FlussLZ4BlockInputStream(src);
                default:
                    throw new CorruptMessageException(
                            "Records data of compression type " + type + " is not a frame.");
            }
        } catch (IOException e) {
            throw new CorruptMessageException("Invalid " + type + " frame header.", e);
        }
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        LogCompressionInfo that = (LogCompressionInfo) o;
        return compressionLevel == that.compressionLevel && compressionType == that.compressionType;
    }

    @Override
    public int hashCode() {
        return Objects.hash(compressionType, compressionLevel);
    }

    @Override
    public String toString() {
        return compressionLevel == -1
                ? compressionType.toString()
                : compressionType + "-" + compressionLevel;
    }

    /** An {@link OutputStream} writing into a fixed region of an array. */
    private static final class BoundedOutputStream extends OutputStream {
        private final byte[] buffer;
        private final int offset;
        private final int capacity;
        private int written;

        private BoundedOutputStream(byte[] buffer, int offset, int capacity) {
            this.buffer = buffer;
            this.offset = offset;
            this.capacity = capacity;
        }

        @Override
        public void write(int b) throws IOException {
            if (written == capacity) {
                throw new OutputFullException();
            }
            buffer[offset + written++] = (byte) b;
        }

        @Override
        public void write(byte[] b, int off, int len) throws IOException {
            if (len > capacity - written) {
                throw new OutputFullException();
            }
            System.arraycopy(b, off, buffer, offset + written, len);
            written += len;
        }
    }

    /** An {@link InputStream} reading the remaining bytes of a {@link ByteBuffer}. */
    private static final class ByteBufferInputStream extends InputStream {
        private final ByteBuffer buffer;

        private ByteBufferInputStream(ByteBuffer buffer) {
            this.buffer = buffer;
        }

        @Override
        public int read() {
            return buffer.hasRemaining() ? buffer.get() & 0xFF : -1;
        }

        @Override
        public int read(byte[] b, int off, int len) {
            if (len == 0) {
                return 0;
            }
            if (!buffer.hasRemaining()) {
                return -1;
            }
            int n = Math.min(len, buffer.remaining());
            buffer.get(b, off, n);
            return n;
        }

        @Override
        public int available() {
            return buffer.remaining();
        }
    }

    /** Thrown when the compressed bytes don't fit into the output region. */
    private static final class OutputFullException extends IOException {
        private static final long serialVersionUID = 1L;

        private OutputFullException() {
            super("Compressed output exceeds the available space");
        }
    }
}
