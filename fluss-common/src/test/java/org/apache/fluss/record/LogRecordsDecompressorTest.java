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

import org.apache.fluss.compression.LogCompressionInfo;
import org.apache.fluss.compression.LogCompressionType;
import org.apache.fluss.exception.CorruptMessageException;
import org.apache.fluss.exception.CorruptRecordException;
import org.apache.fluss.exception.RecordTooLargeException;
import org.apache.fluss.exception.UnsupportedVersionException;
import org.apache.fluss.memory.ManagedPagedOutputView;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.memory.TestingMemorySegmentPool;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.row.compacted.CompactedRow;
import org.apache.fluss.utils.CloseableIterator;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.apache.fluss.record.ChangeType.DELETE;
import static org.apache.fluss.record.ChangeType.INSERT;
import static org.apache.fluss.record.LogRecordBatchFormat.COMPRESSION_CODEC_MASK;
import static org.apache.fluss.record.LogRecordBatchFormat.LENGTH_OFFSET;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_MAGIC_VALUE_V0;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_MAGIC_VALUE_V2;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_MAGIC_VALUE_V3;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_OVERHEAD;
import static org.apache.fluss.record.LogRecordBatchFormat.attributeOffset;
import static org.apache.fluss.record.LogRecordBatchFormat.recordBatchHeaderSize;
import static org.apache.fluss.record.LogRecordBatchFormat.recordsCountOffset;
import static org.apache.fluss.record.TestData.DATA1_ROW_TYPE;
import static org.apache.fluss.record.TestData.DEFAULT_SCHEMA_ID;
import static org.apache.fluss.record.TestData.TEST_SCHEMA_GETTER;
import static org.apache.fluss.testutils.DataTestUtils.compactedRow;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link LogRecordsDecompressor}. */
class LogRecordsDecompressorTest {

    private static final int MAX_UNCOMPRESSED_SIZE = 1024 * 1024;

    @Test
    void testDecompressMixedBatches() throws Exception {
        MemoryLogRecords records = threeBatches();
        List<LogRecordBatch> original = batches(records);
        assertThat(original.get(0).magic()).isEqualTo(LOG_MAGIC_VALUE_V3);
        assertThat(original.get(1).compressionType()).isEqualTo(LogCompressionType.NONE);
        assertThat(original.get(2).magic()).isEqualTo(LOG_MAGIC_VALUE_V3);

        LogRecords decompressed = decompress(records, LogFormat.COMPACTED);
        assertDecompressed(original, batches(decompressed));
    }

    @Test
    void testDecompressStopsAtMaxBytes() throws Exception {
        MemoryLogRecords records = threeBatches();
        List<LogRecordBatch> original = batches(records);

        // the first batch is returned even if it is larger than the limit
        List<LogRecordBatch> first =
                batches(
                        LogRecordsDecompressor.decompressBatches(
                                records, LogFormat.COMPACTED, MAX_UNCOMPRESSED_SIZE, 1));
        assertDecompressed(original.subList(0, 1), first);

        // the result is cut at a batch boundary once it holds the limit
        List<LogRecordBatch> two =
                batches(
                        LogRecordsDecompressor.decompressBatches(
                                records,
                                LogFormat.COMPACTED,
                                MAX_UNCOMPRESSED_SIZE,
                                first.get(0).sizeInBytes() + 1));
        assertDecompressed(original.subList(0, 2), two);
    }

    @Test
    void testDecompressRejectsTooLargeBatch() throws Exception {
        MemoryLogRecords records = threeBatches();
        assertThatThrownBy(
                        () ->
                                LogRecordsDecompressor.decompressBatches(
                                        records, LogFormat.COMPACTED, 64, Integer.MAX_VALUE))
                .isInstanceOf(CorruptMessageException.class)
                .hasMessageContaining("larger than 64 bytes when uncompressed");
    }

    @Test
    void testValidateCompressedBatches() throws Exception {
        MemoryLogRecords records = threeBatches();
        LogRecordsDecompressor.validateCompressedBatches(
                records, LogFormat.COMPACTED, MAX_UNCOMPRESSED_SIZE);
        // the limit is the exact size of the largest uncompressed records data
        int largest = 0;
        for (LogRecordBatch batch : batches(decompress(records, LogFormat.COMPACTED))) {
            largest =
                    Math.max(
                            largest,
                            batch.sizeInBytes() - recordBatchHeaderSize(LOG_MAGIC_VALUE_V0));
        }
        LogRecordsDecompressor.validateCompressedBatches(records, LogFormat.COMPACTED, largest);
        int tooSmall = largest - 1;
        assertThatThrownBy(
                        () ->
                                LogRecordsDecompressor.validateCompressedBatches(
                                        records, LogFormat.COMPACTED, tooSmall))
                .isInstanceOf(RecordTooLargeException.class)
                .hasMessageContaining("larger than " + tooSmall + " bytes when uncompressed");
    }

    @Test
    void testValidateRejectsInvalidCompressedBatches() throws Exception {
        LogCompressionInfo zstd = new LogCompressionInfo(LogCompressionType.ZSTD, 3);
        byte[] valid = toBytes(batch(0, zstd, rows(0, 100), INSERT));

        // the frame is cut off
        byte[] truncated = Arrays.copyOf(valid, valid.length - 8);
        MemorySegment.wrap(truncated).putInt(LENGTH_OFFSET, truncated.length - LOG_OVERHEAD);
        assertInvalid(truncated, LogFormat.COMPACTED, CorruptRecordException.class, "frame");

        // the header counts more records than the frame holds
        byte[] wrongCount = valid.clone();
        MemorySegment.wrap(wrongCount).putInt(recordsCountOffset(LOG_MAGIC_VALUE_V3), 101);
        assertInvalid(
                wrongCount,
                LogFormat.COMPACTED,
                CorruptRecordException.class,
                "holds 100 records, but its header says 101");

        // a codec this version doesn't know
        byte[] unknownCodec = valid.clone();
        int attributeOffset = attributeOffset(LOG_MAGIC_VALUE_V3);
        unknownCodec[attributeOffset] |= COMPRESSION_CODEC_MASK;
        assertInvalid(
                unknownCodec,
                LogFormat.COMPACTED,
                UnsupportedVersionException.class,
                "Unknown compression codec id 7");

        // INDEXED batches are never compressed
        assertInvalid(valid, LogFormat.INDEXED, CorruptRecordException.class, "INDEXED");

        // an ARROW batch repeats the codec of its Arrow IPC body in the header
        LogRecordsDecompressor.validateCompressedBatches(
                MemoryLogRecords.pointToBytes(valid), LogFormat.ARROW, 1);
    }

    private static void assertInvalid(
            byte[] batch, LogFormat logFormat, Class<? extends Exception> error, String message) {
        assertThatThrownBy(
                        () ->
                                LogRecordsDecompressor.validateCompressedBatches(
                                        MemoryLogRecords.pointToBytes(batch),
                                        logFormat,
                                        MAX_UNCOMPRESSED_SIZE))
                .isInstanceOf(error)
                .hasMessageContaining(message);
    }

    private static LogRecords decompress(LogRecords records, LogFormat logFormat) throws Exception {
        return LogRecordsDecompressor.decompressBatches(
                records, logFormat, MAX_UNCOMPRESSED_SIZE, Integer.MAX_VALUE);
    }

    @Test
    void testDecompressFileRecords(@TempDir File tempDir) throws Exception {
        MemoryLogRecords records = threeBatches();
        try (FileLogRecords file = FileLogRecords.open(new File(tempDir, "test.log"))) {
            file.append(records);
            file.flush();
            LogRecords decompressed = decompress(file, LogFormat.COMPACTED);
            assertThat(decompressed).isInstanceOf(MemoryLogRecords.class);
            assertDecompressed(batches(records), batches(decompressed));
        }
    }

    @Test
    void testUncompressedRecordsAreReturnedAsIs() throws Exception {
        MemoryLogRecords records = batch(0, LogCompressionInfo.NO_COMPRESSION, rows(0, 50), INSERT);
        assertThat(decompress(records, LogFormat.COMPACTED)).isSameAs(records);
        // ARROW batches keep the codec inside the Arrow IPC body
        MemoryLogRecords compressed = threeBatches();
        assertThat(decompress(compressed, LogFormat.ARROW)).isSameAs(compressed);
    }

    private static void assertDecompressed(
            List<LogRecordBatch> original, List<LogRecordBatch> decompressed) throws Exception {
        assertThat(decompressed).hasSameSizeAs(original);
        for (int i = 0; i < original.size(); i++) {
            LogRecordBatch before = original.get(i);
            LogRecordBatch after = decompressed.get(i);
            after.ensureValid();
            assertThat(after.compressionType()).isEqualTo(LogCompressionType.NONE);
            if (before.compressionType() != LogCompressionType.NONE) {
                // the magic every reader knows
                assertThat(after.magic()).isEqualTo(LOG_MAGIC_VALUE_V0);
            }
            assertThat(after.baseLogOffset()).isEqualTo(before.baseLogOffset());
            assertThat(after.lastLogOffset()).isEqualTo(before.lastLogOffset());
            assertThat(after.getRecordCount()).isEqualTo(before.getRecordCount());
            assertThat(after.writerId()).isEqualTo(before.writerId());
            assertThat(after.batchSequence()).isEqualTo(before.batchSequence());
            assertThat(after.schemaId()).isEqualTo(before.schemaId());
            assertThat(after.commitTimestamp()).isEqualTo(before.commitTimestamp());
            assertThat(readAll(after)).isEqualTo(readAll(before));
        }
    }

    private static MemoryLogRecords threeBatches() throws Exception {
        LogCompressionInfo zstd = new LogCompressionInfo(LogCompressionType.ZSTD, 3);
        LogCompressionInfo lz4 = new LogCompressionInfo(LogCompressionType.LZ4_FRAME, -1);
        List<MemoryLogRecords> parts = new ArrayList<>();
        parts.add(batch(0, zstd, rows(0, 100), INSERT));
        parts.add(batch(100, LogCompressionInfo.NO_COMPRESSION, rows(100, 20), DELETE));
        parts.add(batch(120, lz4, rows(120, 100), INSERT));
        int size = parts.stream().mapToInt(MemoryLogRecords::sizeInBytes).sum();
        ByteBuffer buffer = ByteBuffer.allocate(size);
        for (MemoryLogRecords part : parts) {
            byte[] bytes = new byte[part.sizeInBytes()];
            part.getMemorySegment().get(part.getPosition(), bytes, 0, bytes.length);
            buffer.put(bytes);
        }
        buffer.flip();
        return MemoryLogRecords.pointToByteBuffer(buffer);
    }

    private static MemoryLogRecords batch(
            long baseOffset,
            LogCompressionInfo compression,
            List<CompactedRow> rows,
            ChangeType changeType)
            throws Exception {
        MemoryLogRecordsCompactedBuilder builder =
                MemoryLogRecordsCompactedBuilder.builder(
                        baseOffset,
                        DEFAULT_SCHEMA_ID,
                        Integer.MAX_VALUE,
                        LOG_MAGIC_VALUE_V2,
                        new ManagedPagedOutputView(new TestingMemorySegmentPool(1024 * 1024)),
                        false,
                        compression);
        for (CompactedRow row : rows) {
            builder.append(changeType, row);
        }
        builder.setWriterState(42L, (int) baseOffset);
        builder.close();
        byte[] bytes = toBytes(MemoryLogRecords.pointToBytesView(builder.build()));
        DefaultLogRecordBatch batch =
                (DefaultLogRecordBatch)
                        MemoryLogRecords.pointToBytes(bytes).batches().iterator().next();
        // the server sets the commit timestamp and leader epoch when it appends a batch
        batch.setCommitTimestamp(1000L + baseOffset);
        batch.setLeaderEpoch(3);
        return MemoryLogRecords.pointToBytes(bytes);
    }

    private static byte[] toBytes(MemoryLogRecords records) {
        byte[] bytes = new byte[records.sizeInBytes()];
        records.getMemorySegment().get(records.getPosition(), bytes, 0, bytes.length);
        return bytes;
    }

    private static List<CompactedRow> rows(int start, int count) {
        List<CompactedRow> rows = new ArrayList<>();
        for (int i = start; i < start + count; i++) {
            rows.add(compactedRow(DATA1_ROW_TYPE, new Object[] {i, "status-" + (i % 4)}));
        }
        return rows;
    }

    private static List<LogRecordBatch> batches(LogRecords records) {
        List<LogRecordBatch> batches = new ArrayList<>();
        records.batches().forEach(batches::add);
        return batches;
    }

    private static List<String> readAll(LogRecordBatch batch) throws Exception {
        List<String> result = new ArrayList<>();
        try (LogRecordReadContext ctx =
                        LogRecordReadContext.createCompactedRowReadContext(
                                DATA1_ROW_TYPE, DEFAULT_SCHEMA_ID, TEST_SCHEMA_GETTER);
                CloseableIterator<LogRecord> it = batch.records(ctx)) {
            while (it.hasNext()) {
                LogRecord record = it.next();
                result.add(
                        record.logOffset()
                                + ":"
                                + record.timestamp()
                                + ":"
                                + record.getChangeType()
                                + ":"
                                + record.getRow().getInt(0)
                                + ":"
                                + record.getRow().getString(1));
            }
        }
        return result;
    }
}
