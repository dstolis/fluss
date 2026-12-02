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
import org.apache.fluss.memory.ManagedPagedOutputView;
import org.apache.fluss.memory.MemorySegment;
import org.apache.fluss.memory.TestingMemorySegmentPool;
import org.apache.fluss.row.compacted.CompactedRow;
import org.apache.fluss.utils.CloseableIterator;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.stream.Stream;

import static org.apache.fluss.record.ChangeType.APPEND_ONLY;
import static org.apache.fluss.record.ChangeType.DELETE;
import static org.apache.fluss.record.ChangeType.INSERT;
import static org.apache.fluss.record.LogRecordBatch.CURRENT_LOG_MAGIC_VALUE;
import static org.apache.fluss.record.LogRecordBatchFormat.COMPRESSION_CODEC_MASK;
import static org.apache.fluss.record.LogRecordBatchFormat.COMPRESSION_CODEC_SHIFT;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_MAGIC_VALUE_V3;
import static org.apache.fluss.record.LogRecordBatchFormat.NO_LEADER_EPOCH;
import static org.apache.fluss.record.TestData.DATA1_ROW_TYPE;
import static org.apache.fluss.record.TestData.DEFAULT_SCHEMA_ID;
import static org.apache.fluss.record.TestData.TEST_SCHEMA_GETTER;
import static org.apache.fluss.testutils.DataTestUtils.compactedRow;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for batch-level compression of {@link MemoryLogRecordsCompactedBuilder}. */
class MemoryLogRecordsCompactedCompressionTest {

    private static final int ZSTD_FRAME_MAGIC = 0xFD2FB528;
    private static final int LZ4_FRAME_MAGIC = 0x184D2204;

    static Collection<LogCompressionInfo> compressions() {
        return Arrays.asList(
                new LogCompressionInfo(LogCompressionType.LZ4_FRAME, -1),
                new LogCompressionInfo(LogCompressionType.ZSTD, 1),
                new LogCompressionInfo(LogCompressionType.ZSTD, 3));
    }

    static Stream<Arguments> compressionsAndPageSizes() {
        // small pages so that the records span many segments, and a page that holds all records
        return compressions().stream()
                .flatMap(c -> Stream.of(Arguments.of(c, 256), Arguments.of(c, 1024 * 1024)));
    }

    @ParameterizedTest
    @MethodSource("compressionsAndPageSizes")
    void testCompressedRoundTrip(LogCompressionInfo compression, int pageSize) throws Exception {
        List<CompactedRow> rows = repetitiveRows(500);
        MemoryLogRecordsCompactedBuilder builder = createBuilder(false, compression, pageSize);
        List<ChangeType> changeTypes = new ArrayList<>();
        for (int i = 0; i < rows.size(); i++) {
            ChangeType changeType = i % 3 == 0 ? DELETE : INSERT;
            changeTypes.add(changeType);
            builder.append(changeType, rows.get(i));
        }
        builder.setWriterState(7L, 13);
        builder.close();
        int uncompressedSize = builder.getSizeInBytes();

        DefaultLogRecordBatch batch = singleBatch(builder);
        batch.ensureValid();
        // only compressed batches use the new magic
        assertThat(batch.magic()).isEqualTo(LOG_MAGIC_VALUE_V3);
        assertThat(batch.compressionType()).isEqualTo(compression.getCompressionType());
        assertThat(batch.leaderEpoch()).isEqualTo(NO_LEADER_EPOCH);
        assertThat(batch.sizeInBytes()).isLessThan(uncompressedSize / 2);
        assertThat(batch.getRecordCount()).isEqualTo(rows.size());
        assertThat(batch.writerId()).isEqualTo(7L);
        assertThat(batch.batchSequence()).isEqualTo(13);
        assertRows(batch, rows, changeTypes);

        // a retry with new writer state only rewrites the header of the compressed batch
        builder.resetWriterState(8L, 20);
        DefaultLogRecordBatch retried = singleBatch(builder);
        retried.ensureValid();
        assertThat(retried.writerId()).isEqualTo(8L);
        assertThat(retried.batchSequence()).isEqualTo(20);
        assertThat(retried.sizeInBytes()).isEqualTo(batch.sizeInBytes());
        assertRows(retried, rows, changeTypes);
    }

    @Test
    void testIncompressibleBatchStaysUncompressed() throws Exception {
        CompactedRow row = compactedRow(DATA1_ROW_TYPE, new Object[] {1, "a"});
        MemoryLogRecordsCompactedBuilder builder =
                createBuilder(true, new LogCompressionInfo(LogCompressionType.ZSTD, 3), 1024);
        builder.append(APPEND_ONLY, row);
        builder.close();

        DefaultLogRecordBatch batch = singleBatch(builder);
        batch.ensureValid();
        assertThat(batch.magic()).isEqualTo(CURRENT_LOG_MAGIC_VALUE);
        assertThat(batch.compressionType()).isEqualTo(LogCompressionType.NONE);
        assertThat(batch.sizeInBytes()).isEqualTo(builder.getSizeInBytes());
        assertRows(batch, Arrays.asList(row), Arrays.asList(APPEND_ONLY));
    }

    @Test
    void testEmptyCompressedBatch() throws Exception {
        MemoryLogRecordsCompactedBuilder builder =
                createBuilder(false, new LogCompressionInfo(LogCompressionType.ZSTD, 3), 1024);
        builder.close();

        DefaultLogRecordBatch batch = singleBatch(builder);
        batch.ensureValid();
        assertThat(batch.magic()).isEqualTo(CURRENT_LOG_MAGIC_VALUE);
        assertThat(batch.compressionType()).isEqualTo(LogCompressionType.NONE);
        assertThat(batch.getRecordCount()).isEqualTo(0);
        assertThat(batch.sizeInBytes())
                .isEqualTo(LogRecordBatchFormat.recordBatchHeaderSize(CURRENT_LOG_MAGIC_VALUE));
        assertRows(batch, new ArrayList<>(), new ArrayList<>());
    }

    @Test
    void testUncompressedAttributesUnchanged() throws Exception {
        for (boolean appendOnly : new boolean[] {true, false}) {
            MemoryLogRecordsCompactedBuilder builder =
                    createBuilder(appendOnly, LogCompressionInfo.NO_COMPRESSION, 1024);
            builder.append(
                    appendOnly ? APPEND_ONLY : INSERT,
                    compactedRow(DATA1_ROW_TYPE, new Object[] {1, "a"}));
            builder.close();
            MemoryLogRecords records = MemoryLogRecords.pointToBytesView(builder.build());
            assertThat(records.batches().iterator().next().magic())
                    .isEqualTo(LogRecordBatch.CURRENT_LOG_MAGIC_VALUE);
            byte attributes =
                    records.getMemorySegment()
                            .get(
                                    records.getPosition()
                                            + LogRecordBatchFormat.attributeOffset(
                                                    LogRecordBatch.CURRENT_LOG_MAGIC_VALUE));
            // the same attribute byte as before compression support was added
            assertThat(attributes).isEqualTo((byte) (appendOnly ? 1 : 0));
        }
    }

    @Test
    void testServerSetsLeaderEpochOfCompressedBatch() throws Exception {
        DefaultLogRecordBatch batch = singleBatch(compressedBuilder());
        batch.setLeaderEpoch(5);
        assertThat(batch.leaderEpoch()).isEqualTo(5);
        batch.ensureValid();
    }

    @ParameterizedTest
    @MethodSource("compressions")
    void testCodecBitsAndFrameLayout(LogCompressionInfo compression) throws Exception {
        MemoryLogRecordsCompactedBuilder builder = createBuilder(false, compression, 1024);
        for (CompactedRow row : repetitiveRows(100)) {
            builder.append(INSERT, row);
        }
        builder.close();
        byte[] bytes = batchBytes(builder);
        int attributes = bytes[LogRecordBatchFormat.attributeOffset(LOG_MAGIC_VALUE_V3)] & 0xFF;
        // the codec id is held by attribute bits 1-3
        assertThat((attributes & COMPRESSION_CODEC_MASK) >>> COMPRESSION_CODEC_SHIFT)
                .isEqualTo(compression.getCompressionType().id());
        // the frame starts right after the header, there is no uncompressed-size prefix
        int frameMagic =
                ByteBuffer.wrap(bytes)
                        .order(ByteOrder.LITTLE_ENDIAN)
                        .getInt(LogRecordBatchFormat.recordBatchHeaderSize(LOG_MAGIC_VALUE_V3));
        assertThat(frameMagic)
                .isEqualTo(
                        compression.getCompressionType() == LogCompressionType.ZSTD
                                ? ZSTD_FRAME_MAGIC
                                : LZ4_FRAME_MAGIC);
    }

    @Test
    void testDisableAndEnableCompression() throws Exception {
        MemoryLogRecordsCompactedBuilder builder = compressedBuilder();
        DefaultLogRecordBatch compressed = singleBatch(builder);
        int compressedSize = compressed.sizeInBytes();
        assertThat(builder.isCompressed()).isTrue();

        // a tablet server without compressed batches gets the uncompressed batch
        builder.setCompressionEnabled(false);
        DefaultLogRecordBatch uncompressed = singleBatch(builder);
        uncompressed.ensureValid();
        assertThat(builder.isCompressed()).isFalse();
        assertThat(uncompressed.magic()).isEqualTo(CURRENT_LOG_MAGIC_VALUE);
        assertThat(uncompressed.compressionType()).isEqualTo(LogCompressionType.NONE);
        assertThat(uncompressed.sizeInBytes()).isEqualTo(builder.getSizeInBytes());
        assertRows(uncompressed, repetitiveRows(100), nTimes(INSERT, 100));

        // enabling it again reuses the compressed records
        builder.setCompressionEnabled(true);
        DefaultLogRecordBatch again = singleBatch(builder);
        again.ensureValid();
        assertThat(again.sizeInBytes()).isEqualTo(compressedSize);
        assertRows(again, repetitiveRows(100), nTimes(INSERT, 100));
    }

    @Test
    void testTruncatedFrame() throws Exception {
        byte[] bytes = batchBytes(compressedBuilder());
        // cut the frame in half but keep the header's record count
        byte[] truncated = Arrays.copyOf(bytes, bytes.length - (bytes.length - headerSize()) / 2);
        MemorySegment.wrap(truncated)
                .putInt(
                        LogRecordBatchFormat.LENGTH_OFFSET,
                        truncated.length - LogRecordBatchFormat.LOG_OVERHEAD);
        // the CRC no longer matches, the reader must still fail cleanly without checking it
        LogRecordBatch batch = pointTo(truncated);
        assertThatThrownBy(() -> assertRows(batch, repetitiveRows(100), nTimes(INSERT, 100)))
                .isInstanceOf(CorruptMessageException.class);
    }

    @Test
    void testRecordCountLowerThanFrame() throws Exception {
        byte[] bytes = batchBytes(compressedBuilder());
        // the frame holds 100 records, the header claims 99
        MemorySegment.wrap(bytes)
                .putInt(LogRecordBatchFormat.recordsCountOffset(LOG_MAGIC_VALUE_V3), 99);
        LogRecordBatch batch = pointTo(bytes);
        assertThatThrownBy(() -> assertRows(batch, repetitiveRows(99), nTimes(INSERT, 99)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Incorrect declared batch size");
    }

    @Test
    void testRecordCountHigherThanFrame() throws Exception {
        byte[] bytes = batchBytes(compressedBuilder());
        MemorySegment.wrap(bytes)
                .putInt(LogRecordBatchFormat.recordsCountOffset(LOG_MAGIC_VALUE_V3), 101);
        LogRecordBatch batch = pointTo(bytes);
        assertThatThrownBy(() -> assertRows(batch, repetitiveRows(101), nTimes(INSERT, 101)))
                .isInstanceOf(CorruptMessageException.class)
                .hasMessageContaining("frame ended before all 101 records");
    }

    @Test
    void testGarbageFrame() throws Exception {
        byte[] bytes = batchBytes(compressedBuilder());
        for (int i = headerSize(); i < bytes.length; i++) {
            bytes[i] = (byte) i;
        }
        LogRecordBatch batch = pointTo(bytes);
        assertThatThrownBy(() -> assertRows(batch, repetitiveRows(100), nTimes(INSERT, 100)))
                .isInstanceOf(CorruptMessageException.class);
    }

    @Test
    void testUnknownCompressionCodec() throws Exception {
        byte[] bytes = batchBytes(compressedBuilder());
        int attributeOffset = LogRecordBatchFormat.attributeOffset(LOG_MAGIC_VALUE_V3);
        // codec id 7 is reserved
        bytes[attributeOffset] = (byte) (bytes[attributeOffset] | COMPRESSION_CODEC_MASK);
        DefaultLogRecordBatch batch = (DefaultLogRecordBatch) pointTo(bytes);
        assertThatThrownBy(batch::compressionType)
                .isInstanceOf(CorruptMessageException.class)
                .hasMessageContaining("Unknown compression codec id 7");
        assertThatThrownBy(() -> assertRows(batch, repetitiveRows(100), nTimes(INSERT, 100)))
                .isInstanceOf(CorruptMessageException.class);
    }

    private static int headerSize() {
        return LogRecordBatchFormat.recordBatchHeaderSize(LOG_MAGIC_VALUE_V3);
    }

    private static LogRecordBatch pointTo(byte[] bytes) {
        return MemoryLogRecords.pointToBytes(bytes).batches().iterator().next();
    }

    private static List<ChangeType> nTimes(ChangeType changeType, int n) {
        return new ArrayList<>(Collections.nCopies(n, changeType));
    }

    private static MemoryLogRecordsCompactedBuilder compressedBuilder() throws Exception {
        MemoryLogRecordsCompactedBuilder builder =
                createBuilder(false, new LogCompressionInfo(LogCompressionType.ZSTD, 3), 1024);
        for (CompactedRow row : repetitiveRows(100)) {
            builder.append(INSERT, row);
        }
        builder.close();
        return builder;
    }

    private static byte[] batchBytes(MemoryLogRecordsCompactedBuilder builder) throws Exception {
        MemoryLogRecords records = MemoryLogRecords.pointToBytesView(builder.build());
        byte[] bytes = new byte[records.sizeInBytes()];
        records.getMemorySegment().get(records.getPosition(), bytes, 0, bytes.length);
        return bytes;
    }

    private static List<CompactedRow> repetitiveRows(int count) {
        List<CompactedRow> rows = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            rows.add(
                    compactedRow(
                            DATA1_ROW_TYPE, new Object[] {i, "status-" + (i % 4) + "-shipped"}));
        }
        return rows;
    }

    private static DefaultLogRecordBatch singleBatch(MemoryLogRecordsCompactedBuilder builder)
            throws Exception {
        MemoryLogRecords records = MemoryLogRecords.pointToBytesView(builder.build());
        List<LogRecordBatch> batches = new ArrayList<>();
        records.batches().forEach(batches::add);
        assertThat(batches).hasSize(1);
        return (DefaultLogRecordBatch) batches.get(0);
    }

    private static void assertRows(
            LogRecordBatch batch, List<CompactedRow> rows, List<ChangeType> changeTypes)
            throws Exception {
        try (LogRecordReadContext ctx =
                        LogRecordReadContext.createCompactedRowReadContext(
                                DATA1_ROW_TYPE, DEFAULT_SCHEMA_ID, TEST_SCHEMA_GETTER);
                CloseableIterator<LogRecord> it = batch.records(ctx)) {
            for (int i = 0; i < rows.size(); i++) {
                assertThat(it.hasNext()).isTrue();
                LogRecord record = it.next();
                assertThat(record.logOffset()).isEqualTo(i);
                assertThat(record.getChangeType()).isEqualTo(changeTypes.get(i));
                assertThat(record.getRow()).isEqualTo(rows.get(i));
            }
            assertThat(it.hasNext()).isFalse();
        }
    }

    private static MemoryLogRecordsCompactedBuilder createBuilder(
            boolean appendOnly, LogCompressionInfo compression, int pageSize) throws IOException {
        return MemoryLogRecordsCompactedBuilder.builder(
                DEFAULT_SCHEMA_ID,
                Integer.MAX_VALUE,
                new ManagedPagedOutputView(new TestingMemorySegmentPool(pageSize)),
                appendOnly,
                compression);
    }
}
