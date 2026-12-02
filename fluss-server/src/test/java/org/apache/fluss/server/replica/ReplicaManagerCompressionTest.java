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

package org.apache.fluss.server.replica;

import org.apache.fluss.compression.LogCompressionInfo;
import org.apache.fluss.compression.LogCompressionType;
import org.apache.fluss.memory.ManagedPagedOutputView;
import org.apache.fluss.memory.TestingMemorySegmentPool;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.record.ChangeType;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.record.MemoryLogRecordsCompactedBuilder;
import org.apache.fluss.rpc.entity.ProduceLogResultForBucket;
import org.apache.fluss.rpc.protocol.Errors;

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.apache.fluss.record.LogRecordBatchFormat.COMPRESSION_CODEC_MASK;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_MAGIC_VALUE_V2;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_MAGIC_VALUE_V3;
import static org.apache.fluss.record.LogRecordBatchFormat.MAGIC_OFFSET;
import static org.apache.fluss.record.LogRecordBatchFormat.attributeOffset;
import static org.apache.fluss.record.TestData.DATA1;
import static org.apache.fluss.record.TestData.DATA1_ROW_TYPE;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID;
import static org.apache.fluss.record.TestData.DEFAULT_SCHEMA_ID;
import static org.apache.fluss.testutils.DataTestUtils.compactedRow;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsByObject;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests how {@link ReplicaManager} validates the compressed batches a client produces. */
class ReplicaManagerCompressionTest extends ReplicaTestBase {

    @Test
    void testProduceLogRejectsUnknownCompressionCodec() throws Exception {
        TableBucket tb = new TableBucket(DATA1_TABLE_ID, 1);
        makeLogTableAsLeader(tb.getBucket());

        // a V3 batch whose header names a codec this server doesn't know
        MemoryLogRecordsCompactedBuilder builder =
                MemoryLogRecordsCompactedBuilder.builder(
                        0L,
                        DEFAULT_SCHEMA_ID,
                        Integer.MAX_VALUE,
                        LOG_MAGIC_VALUE_V2,
                        new ManagedPagedOutputView(new TestingMemorySegmentPool(64 * 1024)),
                        true,
                        new LogCompressionInfo(LogCompressionType.ZSTD, 3));
        for (int i = 0; i < 100; i++) {
            builder.append(
                    ChangeType.APPEND_ONLY, compactedRow(DATA1_ROW_TYPE, new Object[] {i, "a"}));
        }
        builder.close();
        MemoryLogRecords built = MemoryLogRecords.pointToBytesView(builder.build());
        byte[] bytes = new byte[built.sizeInBytes()];
        built.getMemorySegment().get(built.getPosition(), bytes, 0, bytes.length);
        assertThat(bytes[MAGIC_OFFSET]).isEqualTo(LOG_MAGIC_VALUE_V3);
        bytes[attributeOffset(LOG_MAGIC_VALUE_V3)] |= COMPRESSION_CODEC_MASK;

        CompletableFuture<List<ProduceLogResultForBucket>> future = new CompletableFuture<>();
        replicaManager.appendRecordsToLog(
                20000,
                1,
                Collections.singletonMap(tb, MemoryLogRecords.pointToBytes(bytes)),
                null,
                future::complete);
        assertThat(future.get()).hasSize(1);
        ProduceLogResultForBucket result = future.get().get(0);
        assertThat(result.getErrorCode()).isEqualTo(Errors.UNSUPPORTED_VERSION.code());
        assertThat(result.getErrorMessage()).contains("Unknown compression codec id 7");

        // the batch was not appended
        future = new CompletableFuture<>();
        replicaManager.appendRecordsToLog(
                20000,
                1,
                Collections.singletonMap(tb, genMemoryLogRecordsByObject(DATA1)),
                null,
                future::complete);
        assertThat(future.get()).containsOnly(new ProduceLogResultForBucket(tb, 0, 10L));
    }
}
