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

package org.apache.fluss.server.feature;

import org.apache.fluss.exception.IllegalConfigurationException;
import org.apache.fluss.exception.UnreadableClusterFeatureLevelsException;
import org.apache.fluss.rpc.protocol.feature.ClusterFeatureLevels;
import org.apache.fluss.server.zk.ZooKeeperClient.VersionedData;
import org.apache.fluss.server.zk.data.AppliedClusterFeatures;
import org.apache.fluss.server.zk.data.StoredClusterFeatureLevels;
import org.apache.fluss.server.zk.data.ZkData;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;

import static org.apache.fluss.rpc.protocol.feature.ClusterFeature.LOG_RECORD_BATCH_VERSION;
import static org.apache.fluss.server.feature.AppliedClusterFeatureLevelsFile.FILE_NAME;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests that the finalized cluster feature levels never go down when their ZooKeeper node is lost,
 * rolled back or corrupt.
 */
class ClusterFeatureLevelsRecoveryTest {

    private static final ClusterFeatureLevels BASELINE = ClusterFeatureLevels.baseline();
    private static final ClusterFeatureLevels RAISED = ClusterFeatureLevels.latest();

    @Test
    void testServerStartsWithTheStoredLevels() throws Exception {
        VersionedData<ClusterFeatureLevels> start =
                ClusterFeatures.levelsToStartWith(() -> stored(RAISED, 4), applied(BASELINE, 0));
        assertThat(start.data()).isEqualTo(RAISED);
        assertThat(start.zkVersion()).isEqualTo(4);

        // a new server, or one of a cluster that never raised a level
        start = ClusterFeatures.levelsToStartWith(Optional::empty, Optional.empty());
        assertThat(start.data()).isEqualTo(BASELINE);
        assertThat(start.zkVersion()).isEqualTo(FinalizedClusterFeatures.NO_EPOCH);
    }

    @Test
    void testServerRefusesToStartBelowALevelItApplied() {
        // the node was deleted
        assertThatThrownBy(
                        () ->
                                ClusterFeatures.levelsToStartWith(
                                        Optional::empty, applied(RAISED, 1)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("are missing")
                .hasMessageContaining("Restore the node");
        // the node was rolled back to a lower level
        assertThatThrownBy(
                        () ->
                                ClusterFeatures.levelsToStartWith(
                                        () -> stored(BASELINE, 0), applied(RAISED, 1)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Levels and their epoch never go down");
    }

    @Test
    void testServerStartsWithoutStoredLevelsIfItOnlyAppliedTheStartingOnes() throws Exception {
        // the node of a cluster that never raised a level was lost: the next leading coordinator
        // stores the baseline at epoch 0 again, which is what this server applied
        VersionedData<ClusterFeatureLevels> start =
                ClusterFeatures.levelsToStartWith(Optional::empty, applied(BASELINE, 0));
        assertThat(start.data()).isEqualTo(BASELINE);
        assertThat(start.zkVersion()).isEqualTo(FinalizedClusterFeatures.NO_EPOCH);

        // but not if it applied a later epoch, which the new node would fall behind
        assertThatThrownBy(
                        () ->
                                ClusterFeatures.levelsToStartWith(
                                        Optional::empty, applied(BASELINE, 2)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("at feature epoch 2 before")
                .hasMessageContaining("are missing");
    }

    @Test
    void testServerRefusesToStartBelowAnEpochItApplied() throws Exception {
        // the node was restored with the right levels but a lower epoch, for example by hand
        // without the epoch: clients that saw epoch 5 would ignore the levels of epoch 0
        assertThatThrownBy(
                        () ->
                                ClusterFeatures.levelsToStartWith(
                                        () -> stored(RAISED, 0), applied(RAISED, 5)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("at feature epoch 5 before")
                .hasMessageContaining("\"epoch\":5");

        // the epoch it applied, or a higher one, is fine
        assertThat(
                        ClusterFeatures.levelsToStartWith(
                                        () -> stored(RAISED, 5), applied(RAISED, 5))
                                .zkVersion())
                .isEqualTo(5);
        assertThat(
                        ClusterFeatures.levelsToStartWith(
                                        () -> stored(RAISED, 6), applied(RAISED, 5))
                                .zkVersion())
                .isEqualTo(6);
        // a file written before the epoch was kept does not stop it
        assertThat(
                        ClusterFeatures.levelsToStartWith(
                                        () -> stored(RAISED, 0),
                                        applied(RAISED, StoredClusterFeatureLevels.NO_EPOCH))
                                .zkVersion())
                .isEqualTo(0);
    }

    @Test
    void testServerRefusesToStartAtALevelItDoesNotSupport() {
        // a newer version of the cluster finalized a level this server does not know
        assertThatThrownBy(
                        () ->
                                ClusterFeatures.levelsToStartWith(
                                        () ->
                                                Optional.of(
                                                        new VersionedData<>(
                                                                Collections.singletonMap(
                                                                        LOG_RECORD_BATCH_VERSION
                                                                                .featureName(),
                                                                        4),
                                                                5)),
                                        applied(RAISED, 1)))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining(
                        "does not support the finalized cluster features "
                                + "[log.record-batch.version (supports [2, 3], finalized 4)]");
    }

    @Test
    void testServerStartsWithItsOwnLevelsWhileTheNodeIsCorrupt() throws Exception {
        VersionedData<ClusterFeatureLevels> start =
                ClusterFeatures.levelsToStartWith(
                        ClusterFeatureLevelsRecoveryTest::corrupt, applied(RAISED, 3));
        assertThat(start.data()).isEqualTo(RAISED);
        assertThat(start.zkVersion()).isEqualTo(3);

        // a server that never applied levels can't know them
        assertThatThrownBy(
                        () ->
                                ClusterFeatures.levelsToStartWith(
                                        ClusterFeatureLevelsRecoveryTest::corrupt,
                                        Optional.empty()))
                .isInstanceOf(UnreadableClusterFeatureLevelsException.class)
                .hasMessageContaining("/cluster/features")
                .hasMessageContaining("Set the node to the levels the cluster had");
    }

    @Test
    void testCorruptNodeIsReportedWithHowToRepairIt() {
        for (String content :
                Arrays.asList(
                        "not-json{",
                        "{\"version\":1}",
                        "{\"version\":1,\"levels\":{\"log.record-batch.version\":\"x\"}}",
                        "{\"version\":1,\"epoch\":-1,\"levels\":{}}",
                        "{\"version\":1,\"epoch\":\"x\",\"levels\":{}}")) {
            assertThatThrownBy(
                            () ->
                                    ZkData.ClusterFeaturesZNode.decode(
                                            content.getBytes(StandardCharsets.UTF_8)))
                    .isInstanceOf(UnreadableClusterFeatureLevelsException.class)
                    .hasMessageContaining("can't be read")
                    .hasMessageContaining(FILE_NAME);
        }
    }

    @Test
    void testNodeKeepsTheFeatureEpoch() {
        StoredClusterFeatureLevels stored =
                ZkData.ClusterFeaturesZNode.decode(
                        ZkData.ClusterFeaturesZNode.encode(RAISED.toMap(), 7));
        assertThat(stored.levels()).isEqualTo(RAISED.toMap());
        assertThat(stored.epoch()).isEqualTo(7);
        assertThat(stored.epochOr(2)).isEqualTo(7);

        // a node written by hand without an epoch falls back to the znode version
        stored =
                ZkData.ClusterFeaturesZNode.decode(
                        "{\"version\":1,\"levels\":{\"log.record-batch.version\":3}}"
                                .getBytes(StandardCharsets.UTF_8));
        assertThat(stored.epoch()).isEqualTo(StoredClusterFeatureLevels.NO_EPOCH);
        assertThat(stored.epochOr(2)).isEqualTo(2);
    }

    @Test
    void testAppliedLevelsFileKeepsTheHighestLevels(@TempDir File dir1, @TempDir File dir2)
            throws Exception {
        assertThat(AppliedClusterFeatureLevelsFile.read(Arrays.asList(dir1, dir2))).isEmpty();

        AppliedClusterFeatureLevelsFile.write(Arrays.asList(dir1, dir2), RAISED, 4);
        assertThat(AppliedClusterFeatureLevelsFile.read(Arrays.asList(dir1, dir2)))
                .contains(new StoredClusterFeatureLevels(RAISED.toMap(), 4));

        // a directory added later, or one that lost its file, does not lower the levels or epoch
        AppliedClusterFeatureLevelsFile.write(Collections.singletonList(dir2), BASELINE, 0);
        assertThat(AppliedClusterFeatureLevelsFile.read(Arrays.asList(dir1, dir2)))
                .contains(new StoredClusterFeatureLevels(RAISED.toMap(), 4));
        assertThat(new File(dir1, FILE_NAME + ".tmp")).doesNotExist();

        // a file written before the epoch was kept
        Files.write(
                new File(dir2, FILE_NAME).toPath(),
                "{\"version\":1,\"levels\":{}}".getBytes(StandardCharsets.UTF_8));
        Files.delete(new File(dir1, FILE_NAME).toPath());
        assertThat(AppliedClusterFeatureLevelsFile.read(Arrays.asList(dir1, dir2)))
                .contains(
                        new StoredClusterFeatureLevels(
                                BASELINE.toMap(), StoredClusterFeatureLevels.NO_EPOCH));

        Files.write(new File(dir2, FILE_NAME).toPath(), new byte[] {'{'});
        assertThatThrownBy(() -> AppliedClusterFeatureLevelsFile.read(Arrays.asList(dir1, dir2)))
                .hasMessageContaining("can't be read");
    }

    @Test
    void testCoordinatorRefusesToStartBelowALevelATabletServerApplied() {
        Map<Integer, AppliedClusterFeatures> applied =
                Collections.singletonMap(
                        3,
                        new AppliedClusterFeatures(
                                1,
                                Collections.singletonMap(
                                        LOG_RECORD_BATCH_VERSION.featureName(), 3)));
        // the node is missing, and the cluster would start at the baseline
        assertThatThrownBy(
                        () ->
                                ClusterFeatureManager.checkNoTabletServerAhead(
                                        false, BASELINE, 0, applied))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("are not stored")
                .hasMessageContaining("tablet servers {3=")
                .hasMessageContaining("Restore the node")
                .hasMessageContaining("\"epoch\":1");
        // the node was rolled back to a lower level
        assertThatThrownBy(
                        () ->
                                ClusterFeatureManager.checkNoTabletServerAhead(
                                        true, BASELINE, 1, applied))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("rolled back or replaced");

        // servers at the stored levels and epoch, or behind them, don't stop it
        ClusterFeatureManager.checkNoTabletServerAhead(true, RAISED, 1, applied);
        ClusterFeatureManager.checkNoTabletServerAhead(true, RAISED, 2, applied);
        ClusterFeatureManager.checkNoTabletServerAhead(false, BASELINE, 0, Collections.emptyMap());
    }

    @Test
    void testCoordinatorRefusesToStartBelowAnEpochATabletServerApplied() {
        // the node was restored with the right levels but without the epoch the servers applied
        Map<Integer, AppliedClusterFeatures> applied =
                Collections.singletonMap(0, AppliedClusterFeatures.of(5, RAISED));
        assertThatThrownBy(
                        () ->
                                ClusterFeatureManager.checkNoTabletServerAhead(
                                        true, RAISED, 0, applied))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("at feature epoch 0")
                .hasMessageContaining("\"epoch\":5");
    }

    private static Optional<StoredClusterFeatureLevels> applied(
            ClusterFeatureLevels levels, int epoch) {
        return Optional.of(new StoredClusterFeatureLevels(levels.toMap(), epoch));
    }

    private static Optional<VersionedData<Map<String, Integer>>> stored(
            ClusterFeatureLevels levels, int epoch) {
        return Optional.of(new VersionedData<>(levels.toMap(), epoch));
    }

    private static Optional<VersionedData<Map<String, Integer>>> corrupt() {
        return Optional.of(
                new VersionedData<>(
                        ZkData.ClusterFeaturesZNode.decode(
                                        "not-json{".getBytes(StandardCharsets.UTF_8))
                                .levels(),
                        0));
    }
}
