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

package org.apache.fluss.record;

import org.apache.fluss.annotation.Internal;
import org.apache.fluss.compression.LogCompressionInfo;
import org.apache.fluss.compression.LogCompressionType;
import org.apache.fluss.exception.CorruptMessageException;
import org.apache.fluss.exception.CorruptRecordException;
import org.apache.fluss.exception.RecordTooLargeException;
import org.apache.fluss.exception.UnsupportedVersionException;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.memory.MemorySegmentOutputView;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.utils.crc.Crc32C;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.apache.fluss.record.LogRecordBatchFormat.BASE_OFFSET_LENGTH;
import static org.apache.fluss.record.LogRecordBatchFormat.LENGTH_LENGTH;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_MAGIC_VALUE_V0;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_MAGIC_VALUE_V3;
import static org.apache.fluss.record.LogRecordBatchFormat.crcOffset;
import static org.apache.fluss.record.LogRecordBatchFormat.recordBatchHeaderSize;
import static org.apache.fluss.record.LogRecordBatchFormat.schemaIdOffset;

/**
 * Server side handling of compressed log record batches: validation of the batches a client
 * produces, and the rewrite of compressed COMPACTED batches for readers that can't read them.
 *
 * <p>Compressed batches are rewritten as uncompressed V0 batches, the magic every reader knows and
 * the one an uncompressed COMPACTED batch is written with. This serves readers whose {@code
 * FETCH_LOG} version doesn't support compressed batches: older clients and, during a rolling
 * upgrade, followers that run an older version. The uncompressed records data is exactly what the
 * frame holds, so no schema is needed. The leader epoch, which V0 doesn't have, is dropped, as it
 * is for an uncompressed batch.
 */
@Internal
public final class LogRecordsDecompressor {

    private static final int COPY_BUFFER_SIZE = 8192;

    private LogRecordsDecompressor() {}

    // ------------------------------------------------------------------------------------------
    // Validation of produced batches
    // ------------------------------------------------------------------------------------------

    /**
     * Validates the compression of the batches a client produced, before they are appended to the
     * log. A batch that passes can be read by every reader and can be rewritten by {@link
     * #decompressBatches}, so a batch is never accepted that later fails only for some readers.
     *
     * <p>A compressed COMPACTED batch is read through once from the decompression stream, without a
     * buffer for the uncompressed batch. This checks the frame, the framing of the records, the
     * record count and that the uncompressed records fit in {@code maxUncompressedSize}. The frame
     * carries no uncompressed size, so nothing else bounds the memory a reader needs.
     *
     * @throws UnsupportedVersionException if a batch uses a codec this server doesn't know
     * @throws CorruptRecordException if a batch is compressed for a log format that doesn't support
     *     it, or its frame or records are invalid
     * @throws RecordTooLargeException if the uncompressed records exceed {@code
     *     maxUncompressedSize}
     */
    public static void validateCompressedBatches(
            LogRecords records, LogFormat logFormat, int maxUncompressedSize) {
        for (LogRecordBatch batch : records.batches()) {
            if (batch.magic() < LOG_MAGIC_VALUE_V3) {
                continue;
            }
            LogCompressionType compressionType;
            try {
                compressionType = batch.compressionType();
            } catch (CorruptMessageException e) {
                throw new UnsupportedVersionException(e.getMessage());
            }
            if (compressionType == LogCompressionType.NONE || logFormat == LogFormat.ARROW) {
                // ARROW keeps the codec in the Arrow IPC metadata, the header only repeats it.
                continue;
            }
            if (logFormat != LogFormat.COMPACTED) {
                throw new CorruptRecordException(
                        "Log record batches of the "
                                + logFormat
                                + " log format can't be compressed, but the batch uses "
                                + compressionType
                                + ".");
            }
            validateCompressedRecords(
                    (DefaultLogRecordBatch) batch, compressionType, maxUncompressedSize);
        }
    }

    private static void validateCompressedRecords(
            DefaultLogRecordBatch batch, LogCompressionType compressionType, int maxSize) {
        byte[] buffer = new byte[COPY_BUFFER_SIZE];
        MemorySegment lengthSegment = MemorySegment.wrap(buffer);
        long uncompressedSize = 0;
        int recordCount = 0;
        try (InputStream in = decompressStream(batch, compressionType)) {
            while (true) {
                int lengthBytes = readUpTo(in, buffer, LENGTH_LENGTH);
                if (lengthBytes == 0) {
                    break;
                }
                int recordSize = lengthBytes < LENGTH_LENGTH ? -1 : lengthSegment.getInt(0);
                if (recordSize <= 0) {
                    throw new CorruptRecordException(
                            "Invalid record size in compressed log record batch.");
                }
                uncompressedSize += LENGTH_LENGTH + (long) recordSize;
                if (uncompressedSize > maxSize) {
                    throw tooLarge(maxSize);
                }
                int remaining = recordSize;
                while (remaining > 0) {
                    int n = in.read(buffer, 0, Math.min(buffer.length, remaining));
                    if (n < 0) {
                        throw new CorruptRecordException(
                                "The "
                                        + compressionType
                                        + " frame of the log record batch ended inside a record.");
                    }
                    remaining -= n;
                }
                recordCount++;
            }
        } catch (IOException e) {
            throw new CorruptRecordException(
                    "Invalid " + compressionType + " frame in log record batch.", e);
        }
        if (recordCount != batch.getRecordCount()) {
            throw new CorruptRecordException(
                    "The compressed log record batch holds "
                            + recordCount
                            + " records, but its header says "
                            + batch.getRecordCount()
                            + ".");
        }
    }

    // ------------------------------------------------------------------------------------------
    // Decompression for readers without compressed batches
    // ------------------------------------------------------------------------------------------

    /**
     * Returns the records with every compressed batch decompressed, or the given records if none is
     * compressed. Only COMPACTED batches are rewritten: ARROW batches keep the codec inside the
     * Arrow IPC body.
     *
     * <p>The uncompressed batches are larger than the stored ones, so the result is cut at a batch
     * boundary once it holds {@code maxBytes}. The first batch is always returned, like a fetch
     * does, so the reader makes progress.
     *
     * @param maxUncompressedSize the largest uncompressed records data of one batch, see {@link
     *     #validateCompressedBatches}
     * @param maxBytes the size after which no further batch is returned
     * @throws CorruptMessageException if a compressed batch is invalid or too large
     */
    public static LogRecords decompressBatches(
            LogRecords records, LogFormat logFormat, int maxUncompressedSize, int maxBytes)
            throws IOException {
        if (logFormat != LogFormat.COMPACTED || !hasCompressedBatches(records)) {
            return records;
        }
        MemoryLogRecords memoryRecords = toMemoryLogRecords(records);
        List<byte[]> batches = new ArrayList<>();
        long totalSize = 0;
        for (LogRecordBatch batch : memoryRecords.batches()) {
            if (!batches.isEmpty() && totalSize >= maxBytes) {
                break;
            }
            DefaultLogRecordBatch defaultBatch = (DefaultLogRecordBatch) batch;
            byte[] bytes =
                    isCompressed(batch)
                            ? decompressBatch(defaultBatch, maxUncompressedSize)
                            : copyBatch(defaultBatch);
            if (!batches.isEmpty() && totalSize + bytes.length > Integer.MAX_VALUE) {
                break;
            }
            batches.add(bytes);
            totalSize += bytes.length;
        }
        if (batches.size() == 1) {
            return MemoryLogRecords.pointToBytes(batches.get(0));
        }
        byte[] result = new byte[(int) totalSize];
        int pos = 0;
        for (byte[] batch : batches) {
            System.arraycopy(batch, 0, result, pos, batch.length);
            pos += batch.length;
        }
        return MemoryLogRecords.pointToBytes(result);
    }

    private static boolean hasCompressedBatches(LogRecords records) {
        for (LogRecordBatch batch : records.batches()) {
            if (isCompressed(batch)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isCompressed(LogRecordBatch batch) {
        return batch.magic() >= LOG_MAGIC_VALUE_V3
                && batch.compressionType() != LogCompressionType.NONE;
    }

    private static MemoryLogRecords toMemoryLogRecords(LogRecords records) throws IOException {
        if (records instanceof MemoryLogRecords) {
            return (MemoryLogRecords) records;
        }
        if (records instanceof FileLogRecords) {
            ByteBuffer buffer = ByteBuffer.allocate(records.sizeInBytes());
            ((FileLogRecords) records).readInto(buffer, 0);
            return MemoryLogRecords.pointToByteBuffer(buffer);
        }
        throw new UnsupportedOperationException(
                "Not supported log records type: " + records.getClass().getName());
    }

    private static byte[] copyBatch(DefaultLogRecordBatch batch) {
        byte[] bytes = new byte[batch.sizeInBytes()];
        batch.getSegment().get(batch.getPosition(), bytes, 0, bytes.length);
        return bytes;
    }

    /** Builds the V0 batch, the header is written in front of the decompressed records. */
    private static byte[] decompressBatch(DefaultLogRecordBatch batch, int maxUncompressedSize) {
        int headerSize = recordBatchHeaderSize(LOG_MAGIC_VALUE_V0);
        byte[] bytes = decompressRecords(batch, headerSize, maxUncompressedSize);
        MemorySegment segment = MemorySegment.wrap(bytes);
        MemorySegmentOutputView out = new MemorySegmentOutputView(segment);
        try {
            out.writeLong(batch.baseLogOffset());
            out.writeInt(bytes.length - BASE_OFFSET_LENGTH - LENGTH_LENGTH);
            out.writeByte(LOG_MAGIC_VALUE_V0);
            out.writeLong(batch.commitTimestamp());
            // the CRC is written below
            out.writeUnsignedInt(0);
            out.writeShort(batch.schemaId());
            out.writeByte(batch.isAppendOnly() ? DefaultLogRecordBatch.APPEND_ONLY_FLAG_MASK : 0);
            out.writeInt((int) (batch.lastLogOffset() - batch.baseLogOffset()));
            out.writeLong(batch.writerId());
            out.writeInt(batch.batchSequence());
            out.writeInt(batch.getRecordCount());
            int schemaIdOffset = schemaIdOffset(LOG_MAGIC_VALUE_V0);
            long crc = Crc32C.compute(bytes, schemaIdOffset, bytes.length - schemaIdOffset);
            out.setPosition(crcOffset(LOG_MAGIC_VALUE_V0));
            out.writeUnsignedInt(crc);
        } catch (IOException e) {
            // the header is written into a heap array that is large enough
            throw new IllegalStateException(e);
        }
        return bytes;
    }

    /**
     * Decompresses the records data of the batch into an array that leaves {@code headerSize} bytes
     * free at its start.
     */
    private static byte[] decompressRecords(
            DefaultLogRecordBatch batch, int headerSize, int maxUncompressedSize) {
        LogCompressionType compressionType = batch.compressionType();
        // an array can't be larger, whatever limit is configured
        long maxLength = Math.min((long) headerSize + maxUncompressedSize, Integer.MAX_VALUE - 8);
        int compressedSize = batch.sizeInBytes() - batch.recordsDataOffset();
        byte[] bytes = new byte[(int) Math.min(maxLength, headerSize + 4L * compressedSize + 64)];
        int length = headerSize;
        try (InputStream in = decompressStream(batch, compressionType)) {
            while (true) {
                if (length == bytes.length) {
                    if (length >= maxLength) {
                        if (in.read() < 0) {
                            break;
                        }
                        throw new CorruptMessageException(
                                "Compressed log record batch is larger than "
                                        + maxUncompressedSize
                                        + " bytes when uncompressed.");
                    }
                    bytes = Arrays.copyOf(bytes, (int) Math.min(maxLength, 2L * length));
                }
                int n = in.read(bytes, length, bytes.length - length);
                if (n < 0) {
                    break;
                }
                length += n;
            }
        } catch (IOException e) {
            throw new CorruptMessageException(
                    "Invalid " + compressionType + " frame in log record batch.", e);
        }
        return length == bytes.length ? bytes : Arrays.copyOf(bytes, length);
    }

    // ------------------------------------------------------------------------------------------

    private static InputStream decompressStream(
            DefaultLogRecordBatch batch, LogCompressionType compressionType) {
        int recordsOffset = batch.recordsDataOffset();
        return LogCompressionInfo.decompressStream(
                compressionType,
                batch.getSegment(),
                batch.getPosition() + recordsOffset,
                batch.sizeInBytes() - recordsOffset);
    }

    /** Reads up to {@code length} bytes, fewer only at the end of the stream. */
    private static int readUpTo(InputStream in, byte[] buffer, int length) throws IOException {
        int pos = 0;
        while (pos < length) {
            int n = in.read(buffer, pos, length - pos);
            if (n < 0) {
                break;
            }
            pos += n;
        }
        return pos;
    }

    private static RecordTooLargeException tooLarge(int maxSize) {
        return new RecordTooLargeException(
                "The compressed log record batch is larger than "
                        + maxSize
                        + " bytes when uncompressed.");
    }
}
