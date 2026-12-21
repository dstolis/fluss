/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.server.replica;

import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.remote.RemoteLogSegment;
import org.apache.fluss.rpc.entity.FetchLogResultForBucket;
import org.apache.fluss.server.entity.FetchReqInfo;
import org.apache.fluss.server.log.FetchParams;
import org.apache.fluss.server.log.LogTablet;
import org.apache.fluss.server.log.remote.RemoteLogTestBase;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import static org.apache.fluss.record.LogRecordBatchFormat.LOG_MAGIC_VALUE_V2;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_MAGIC_VALUE_V3;
import static org.apache.fluss.record.TestData.DATA1;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID;
import static org.apache.fluss.rpc.protocol.feature.ClusterFeature.LOG_RECORD_BATCH_VERSION;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsV3;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests that {@link ReplicaManager} serves remote segments of V3 batches to a client whose {@code
 * FETCH_LOG} version can't read them, also on a replica that has not applied level 3.
 */
class ReplicaManagerOldReaderRemoteTest extends RemoteLogTestBase {

    private static final long WRITER_ID = 42L;
    private static final int SEGMENTS = 5;
    private static final int BATCHES_PER_SEGMENT = 3;
    private static final int RECORDS_PER_BATCH = 3;

    /**
     * Remote segments outlive the leader that uploaded them, so a leader that has not applied level
     * 3 yet can hand out segments of V3 batches. An old client must never get such a segment: the
     * recorded batch magic of the segment decides, not the applied level.
     */
    @Test
    void testOldClientGetsRemoteV3SegmentsOfAReplicaBelowLevel3Converted() throws Exception {
        TableBucket tb = new TableBucket(DATA1_TABLE_ID, 0);
        makeLogTableAsLeader(tb, false);
        assertThat(replicaManager.getClusterFeatures().levels().level(LOG_RECORD_BATCH_VERSION))
                .isEqualTo(2);
        LogTablet log = replicaManager.getReplicaOrException(tb).getLogTablet();
        appendV3SegmentsAcceptedByAnotherLeader(log);

        // the closed segments are uploaded, with the highest batch magic they hold, and only the
        // last ones are kept locally
        remoteLogTaskScheduler.triggerPeriodicScheduledTasks();
        List<RemoteLogSegment> remoteSegments =
                remoteLogManager.remoteLogTablet(tb).allRemoteLogSegments();
        assertThat(remoteSegments)
                .isNotEmpty()
                .allSatisfy(
                        segment ->
                                assertThat(segment.maxBatchMagic()).isEqualTo(LOG_MAGIC_VALUE_V3));
        assertThat(log.localLogStartOffset()).isGreaterThan(0L);

        // the old client gets the batches of the first remote segment converted to V2
        FetchLogResultForBucket result = fetch(oldClient(), tb);
        assertThat(result.failed()).isFalse();
        assertThat(result.fetchFromRemote())
                .as("a remote segment of V3 batches handed out to an old client")
                .isFalse();
        List<LogRecordBatch> batches = new ArrayList<>();
        result.records().batches().forEach(batches::add);
        assertThat(batches).isNotEmpty();
        assertThat(batches.get(0).baseLogOffset()).isZero();
        for (LogRecordBatch batch : batches) {
            batch.ensureValid();
            assertThat(batch.magic()).isEqualTo(LOG_MAGIC_VALUE_V2);
        }

        // a client that reads V3 gets the segments as stored
        FetchParams newClient = new FetchParams(-1, Integer.MAX_VALUE);
        newClient.setReaderMaxBatchMagic(LOG_MAGIC_VALUE_V3);
        FetchLogResultForBucket asStored = fetch(newClient, tb);
        assertThat(asStored.fetchFromRemote()).isTrue();
        assertThat(asStored.remoteLogFetchInfo().remoteLogSegmentList().get(0).maxBatchMagic())
                .isEqualTo(LOG_MAGIC_VALUE_V3);
    }

    /**
     * Appends segments of V3 batches the way a follower copies them, as if a leader that applied
     * level 3 accepted them before this replica became leader.
     */
    private void appendV3SegmentsAcceptedByAnotherLeader(LogTablet log) throws Exception {
        long offset = 0L;
        int batchSequence = 0;
        for (int i = 0; i < SEGMENTS; i++) {
            for (int j = 0; j < BATCHES_PER_SEGMENT; j++) {
                log.appendAsFollower(
                        genMemoryLogRecordsV3(
                                DATA1.subList(0, RECORDS_PER_BATCH),
                                WRITER_ID,
                                (short) 0,
                                batchSequence++,
                                false,
                                offset));
                offset += RECORDS_PER_BATCH;
            }
            log.flush(true);
            // leave the last segment active
            if (i != SEGMENTS - 1) {
                log.roll(Optional.empty());
            }
        }
        log.updateHighWatermark(log.localLogEndOffset());
    }

    private static FetchParams oldClient() {
        FetchParams params = new FetchParams(-1, Integer.MAX_VALUE);
        params.setReaderMaxBatchMagic(LOG_MAGIC_VALUE_V2);
        return params;
    }

    private FetchLogResultForBucket fetch(FetchParams params, TableBucket tb) throws Exception {
        CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> fetched =
                new CompletableFuture<>();
        replicaManager.fetchLogRecords(
                params,
                Collections.singletonMap(tb, new FetchReqInfo(tb.getTableId(), 0L, 1024 * 1024)),
                null,
                fetched::complete);
        return fetched.get().get(tb);
    }
}
