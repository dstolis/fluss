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

import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.record.LogRecordBatch;
import org.apache.fluss.record.LogRecords;
import org.apache.fluss.record.MemoryLogRecords;
import org.apache.fluss.rpc.entity.FetchLogResultForBucket;
import org.apache.fluss.rpc.entity.ProduceLogResultForBucket;
import org.apache.fluss.rpc.protocol.Errors;
import org.apache.fluss.rpc.protocol.feature.ClusterFeatureLevels;
import org.apache.fluss.server.entity.FetchReqInfo;
import org.apache.fluss.server.log.FetchParams;
import org.apache.fluss.server.log.LogTablet;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.apache.fluss.record.LogRecordBatchFormat.LOG_MAGIC_VALUE_V2;
import static org.apache.fluss.record.LogRecordBatchFormat.LOG_MAGIC_VALUE_V3;
import static org.apache.fluss.record.TestData.DATA1;
import static org.apache.fluss.record.TestData.DATA1_TABLE_ID;
import static org.apache.fluss.rpc.protocol.feature.ClusterFeature.LOG_RECORD_BATCH_VERSION;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsByObject;
import static org.apache.fluss.testutils.DataTestUtils.genMemoryLogRecordsV3;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests how {@link ReplicaManager} serves fetches of readers below the finalized batch level. */
class ReplicaManagerFinalizedLevelTest extends ReplicaTestBase {

    @Test
    void testOldReaderFetchParkedAcrossARaiseGetsConvertedBatches() throws Exception {
        TableBucket tb = new TableBucket(DATA1_TABLE_ID, 1);
        makeLogTableAsLeader(tb.getBucket());
        CompletableFuture<List<ProduceLogResultForBucket>> appended = new CompletableFuture<>();
        replicaManager.appendRecordsToLog(
                20000,
                1,
                Collections.singletonMap(tb, genMemoryLogRecordsByObject(DATA1)),
                null,
                appended::complete);
        assertThat(appended.get()).containsOnly(new ProduceLogResultForBucket(tb, 0, 10L));

        // a reader of batches up to V2 waits for new data while the cluster is at level 2
        FetchParams params = new FetchParams(-1, Integer.MAX_VALUE, 1, 60_000L);
        params.setReaderMaxBatchMagic(LOG_MAGIC_VALUE_V2);
        CompletableFuture<Map<TableBucket, FetchLogResultForBucket>> fetched =
                new CompletableFuture<>();
        replicaManager.fetchLogRecords(
                params,
                Collections.singletonMap(tb, new FetchReqInfo(tb.getTableId(), 10L, 1024 * 1024)),
                null,
                fetched::complete);
        assertThat(fetched).isNotDone();

        // the level is raised and a V3 batch arrives, which completes the waiting fetch
        replicaManager.getClusterFeatures().apply(ClusterFeatureLevels.latest());
        appended = new CompletableFuture<>();
        replicaManager.appendRecordsToLog(
                20000,
                1,
                Collections.singletonMap(
                        tb, genMemoryLogRecordsV3(DATA1, 1L, (short) 0, 0, false, 0L)),
                null,
                appended::complete);
        assertThat(appended.get()).containsOnly(new ProduceLogResultForBucket(tb, 10L, 20L));

        FetchLogResultForBucket result = fetched.get().get(tb);
        assertThat(result.failed()).isFalse();
        List<Byte> magics = new ArrayList<>();
        for (LogRecordBatch batch : result.records().batches()) {
            magics.add(batch.magic());
        }
        assertThat(magics).isNotEmpty().allMatch(magic -> magic <= LOG_MAGIC_VALUE_V2);
    }

    /**
     * A replica that has not applied level 3 can hold V3 batches, for example one that took over
     * leadership before it applied the raise: the batches the old leader accepted are in its log.
     * An old client must get them converted, so the batches decide, not the applied level.
     */
    @Test
    void testOldClientGetsV3BatchesOfAReplicaBelowLevel3Converted() throws Exception {
        TableBucket tb = new TableBucket(DATA1_TABLE_ID, 1);
        makeLogTableAsLeader(tb.getBucket());
        assertThat(replicaManager.getClusterFeatures().levels().level(LOG_RECORD_BATCH_VERSION))
                .isEqualTo(2);
        assertThat(append(tb, genMemoryLogRecordsByObject(DATA1)))
                .containsOnly(new ProduceLogResultForBucket(tb, 0, 10L));
        // V3 batches copied the way a follower copies them, as if a leader that applied level 3
        // accepted them before this replica became leader
        LogTablet log = replicaManager.getReplicaOrException(tb).getLogTablet();
        log.appendAsFollower(genMemoryLogRecordsV3(DATA1, 1L, (short) 0, 0, false, 10L));
        log.updateHighWatermark(log.localLogEndOffset());

        FetchParams oldClient = new FetchParams(-1, Integer.MAX_VALUE);
        oldClient.setReaderMaxBatchMagic(LOG_MAGIC_VALUE_V2);
        List<LogRecordBatch> converted = batches(fetchOnce(oldClient, tb).records());
        assertThat(converted).hasSize(2);
        assertThat(converted)
                .allSatisfy(
                        batch -> assertThat(batch.magic()).isLessThanOrEqualTo(LOG_MAGIC_VALUE_V2));
        assertThat(converted.get(1).baseLogOffset()).isEqualTo(10L);
        assertThat(converted.get(1).getRecordCount()).isEqualTo(DATA1.size());
        converted.forEach(LogRecordBatch::ensureValid);

        // a client that reads V3 gets the batches as stored
        FetchParams newClient = new FetchParams(-1, Integer.MAX_VALUE);
        newClient.setReaderMaxBatchMagic(LOG_MAGIC_VALUE_V3);
        assertThat(batches(fetchOnce(newClient, tb).records()).get(1).magic())
                .isEqualTo(LOG_MAGIC_VALUE_V3);
    }

    @Test
    void testFollowerIsRefusedOnlyOnceTheBatchesAreAboveItsMagic() throws Exception {
        TableBucket tb = new TableBucket(DATA1_TABLE_ID, 1);
        makeLogTableAsLeader(
                tb, Arrays.asList(TABLET_SERVER_ID, 2), Arrays.asList(TABLET_SERVER_ID, 2), false);
        replicaManager.getClusterFeatures().apply(ClusterFeatureLevels.latest());
        assertThat(append(tb, genMemoryLogRecordsByObject(DATA1))).hasSize(1);

        // a follower that reads batches up to V2, for example an older tablet server admitted by
        // an older coordinator, still replicates while the log holds no V3 batch
        FetchParams oldFollower = new FetchParams(2, Integer.MAX_VALUE);
        oldFollower.setReaderMaxBatchMagic(LOG_MAGIC_VALUE_V2);
        FetchLogResultForBucket served = fetchOnce(oldFollower, tb);
        assertThat(served.failed()).isFalse();
        assertThat(batches(served.records())).hasSize(1);

        append(tb, genMemoryLogRecordsV3(DATA1, 1L, (short) 0, 0, false, 0L));
        FetchLogResultForBucket refused = fetchOnce(oldFollower, tb);
        assertThat(refused.getErrorCode()).isEqualTo(Errors.UNSUPPORTED_VERSION.code());
        assertThat(refused.getErrorMessage()).contains("Upgrade the follower");

        FetchParams newFollower = new FetchParams(2, Integer.MAX_VALUE);
        newFollower.setReaderMaxBatchMagic(LOG_MAGIC_VALUE_V3);
        List<LogRecordBatch> replicated = batches(fetchOnce(newFollower, tb).records());
        assertThat(replicated.get(1).magic()).isEqualTo(LOG_MAGIC_VALUE_V3);
    }

    private List<ProduceLogResultForBucket> append(TableBucket tb, MemoryLogRecords records)
            throws Exception {
        CompletableFuture<List<ProduceLogResultForBucket>> appended = new CompletableFuture<>();
        replicaManager.appendRecordsToLog(
                20000, 1, Collections.singletonMap(tb, records), null, appended::complete);
        return appended.get();
    }

    private static List<LogRecordBatch> batches(LogRecords records) {
        List<LogRecordBatch> batches = new ArrayList<>();
        records.batches().forEach(batches::add);
        return batches;
    }

    private FetchLogResultForBucket fetchOnce(FetchParams params, TableBucket tb) throws Exception {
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
