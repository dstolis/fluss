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

package org.apache.fluss.client.write;

import org.apache.fluss.client.metadata.TestingMetadataUpdater;
import org.apache.fluss.client.metrics.TestingWriterMetricGroup;
import org.apache.fluss.compression.LogCompressionType;
import org.apache.fluss.config.ConfigOptions;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.config.MemorySize;
import org.apache.fluss.exception.UnsupportedCompressionException;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.PhysicalTablePath;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.metadata.TableDescriptor;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.rpc.entity.ProduceLogResultForBucket;
import org.apache.fluss.rpc.messages.ProduceLogRequest;
import org.apache.fluss.rpc.messages.ProduceLogResponse;
import org.apache.fluss.server.tablet.TestTabletServerGateway;
import org.apache.fluss.utils.ExponentialBackoff;
import org.apache.fluss.utils.clock.SystemClock;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;

import static org.apache.fluss.record.TestData.DATA1_ROW_TYPE;
import static org.apache.fluss.record.TestData.DATA1_SCHEMA;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID;
import static org.apache.fluss.record.TestData.DATA1_TABLE_INFO;
import static org.apache.fluss.record.TestData.DATA1_TABLE_PATH;
import static org.apache.fluss.record.TestData.DEFAULT_REMOTE_DATA_DIR;
import static org.apache.fluss.server.utils.ServerRpcMessageUtils.makeProduceLogResponse;
import static org.apache.fluss.testutils.DataTestUtils.compactedRow;
import static org.apache.fluss.testutils.DataTestUtils.row;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests how the {@link Sender} handles a tablet server on a version without compressed log record
 * batches, as during a rolling upgrade.
 */
final class SenderCompressionTest {

    private static final TableInfo COMPRESSED_TABLE =
            TableInfo.of(
                    DATA1_TABLE_PATH,
                    DATA1_TABLE_ID,
                    1,
                    TableDescriptor.builder()
                            .schema(DATA1_SCHEMA)
                            .distributedBy(3)
                            .property(ConfigOptions.TABLE_LOG_FORMAT, LogFormat.COMPACTED)
                            .property(
                                    ConfigOptions.TABLE_LOG_COMPRESSION_TYPE,
                                    LogCompressionType.ZSTD)
                            .build(),
                    DEFAULT_REMOTE_DATA_DIR,
                    0L,
                    0L);

    private final TableBucket tb1 = new TableBucket(DATA1_TABLE_ID, 0);
    private TestingMetadataUpdater metadataUpdater;
    private RecordAccumulator accumulator;
    private TestingBucketAssigner bucketAssigner;
    private TestingWriterMetricGroup writerMetricGroup;
    private Sender sender;

    @BeforeEach
    void setup() {
        metadataUpdater =
                new TestingMetadataUpdater(
                        Collections.singletonMap(DATA1_TABLE_PATH, DATA1_TABLE_INFO));
        writerMetricGroup = TestingWriterMetricGroup.newInstance();
        bucketAssigner = new TestingBucketAssigner();
        bucketAssigner.setBucketId(tb1.getBucket());
        Configuration conf = new Configuration();
        conf.set(ConfigOptions.CLIENT_WRITER_BUFFER_MEMORY_SIZE, new MemorySize(1024 * 1024));
        conf.set(ConfigOptions.CLIENT_WRITER_BATCH_SIZE, new MemorySize(16 * 1024));
        conf.set(ConfigOptions.CLIENT_WRITER_BUFFER_PAGE_SIZE, new MemorySize(256));
        conf.set(ConfigOptions.CLIENT_WRITER_BATCH_TIMEOUT, Duration.ZERO);
        IdempotenceManager idempotenceManager =
                new IdempotenceManager(
                        false, 5, metadataUpdater.newRandomTabletServerClient(), metadataUpdater);
        accumulator =
                new RecordAccumulator(
                        conf,
                        idempotenceManager,
                        writerMetricGroup,
                        SystemClock.getInstance(),
                        new ExponentialBackoff(1000, 2, 10000, 0),
                        (tableInfo, path) -> bucketAssigner);
        sender =
                new Sender(
                        accumulator,
                        5000,
                        1024 * 1024,
                        (short) -1,
                        Integer.MAX_VALUE,
                        metadataUpdater,
                        idempotenceManager,
                        writerMetricGroup);
    }

    @AfterEach
    void teardown() throws Exception {
        sender.destroyResources();
    }

    @Test
    void testSendsCompressedBatchUncompressedToOldServer() throws Exception {
        CompletableFuture<Exception> future = appendCompactedRows();
        sender.runOnce();
        assertThat(firstBatch().compressionType()).isEqualTo(LogCompressionType.ZSTD);

        // the connection to a tablet server on an older PRODUCE_LOG version rejects it locally
        gateway().failRequest(0, new UnsupportedCompressionException("old server"));
        sender.runOnce();
        LogRecordBatch resent = firstBatch();
        assertThat(resent.compressionType()).isEqualTo(LogCompressionType.NONE);
        assertThat(resent.getRecordCount()).isEqualTo(100);
        // the tablet server never saw the batch, so this is no retry
        assertThat(writerMetricGroup.recordsRetryTotal().getCount()).isZero();

        gateway().response(0, produceLogResponse(0, 100));
        assertThat(future.get()).isNull();

        // the next batch for that tablet server is built uncompressed right away
        CompletableFuture<Exception> next = appendCompactedRows();
        sender.runOnce();
        assertThat(firstBatch().compressionType()).isEqualTo(LogCompressionType.NONE);
        gateway().response(0, produceLogResponse(100, 200));
        assertThat(next.get()).isNull();
    }

    @Test
    void testFailsBatchThatCanNotBeSentUncompressed() throws Exception {
        CompletableFuture<Exception> future = new CompletableFuture<>();
        accumulator.append(
                WriteRecord.forArrowAppend(
                        DATA1_TABLE_INFO,
                        PhysicalTablePath.of(DATA1_TABLE_PATH),
                        row(1, "a"),
                        null),
                (tb, leo, e) -> future.complete(e),
                metadataUpdater.getCluster());
        sender.runOnce();

        // An ARROW batch keeps its codec in the Arrow IPC body. It can't be built again without
        // it, so sending it again would only be rejected again.
        gateway().failRequest(0, new UnsupportedCompressionException("old server"));
        assertThat(future.get()).isInstanceOf(UnsupportedCompressionException.class);

        sender.runOnce();
        assertThat(sender.numOfInFlightBatches(tb1)).isZero();
        assertThat(gateway().pendingRequestSize()).isZero();
    }

    /** Appends 100 rows to bucket {@code tb1}, the future completes with the last row. */
    private CompletableFuture<Exception> appendCompactedRows() throws Exception {
        CompletableFuture<Exception> future = new CompletableFuture<>();
        for (int i = 0; i < 100; i++) {
            accumulator.append(
                    WriteRecord.forCompactedAppend(
                            COMPRESSED_TABLE,
                            PhysicalTablePath.of(DATA1_TABLE_PATH),
                            compactedRow(DATA1_ROW_TYPE, new Object[] {i, "status-" + (i % 4)}),
                            null),
                    i == 99 ? (tb, leo, e) -> future.complete(e) : (tb, leo, e) -> {},
                    metadataUpdater.getCluster());
        }
        return future;
    }

    private TestTabletServerGateway gateway() {
        return (TestTabletServerGateway)
                metadataUpdater.newTabletServerClientForNode(
                        metadataUpdater.leaderFor(DATA1_TABLE_PATH, tb1));
    }

    /** The first batch of the oldest request that waits for a response. */
    private LogRecordBatch firstBatch() {
        ProduceLogRequest request = (ProduceLogRequest) gateway().getRequest(0);
        byte[] records = request.getBucketsReqAt(0).getRecords();
        return MemoryLogRecords.pointToBytes(records).batches().iterator().next();
    }

    private ProduceLogResponse produceLogResponse(long baseOffset, long endOffset) {
        return makeProduceLogResponse(
                Collections.singletonList(
                        new ProduceLogResultForBucket(tb1, baseOffset, endOffset)));
    }
}
