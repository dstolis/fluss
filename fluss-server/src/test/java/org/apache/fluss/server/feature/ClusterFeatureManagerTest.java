/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to you under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.fluss.server.feature;

import org.apache.fluss.cluster.Endpoint;
import org.apache.fluss.exception.InvalidClusterFeatureUpdateException;
import org.apache.fluss.exception.NotCoordinatorLeaderException;
import org.apache.fluss.metadata.DatabaseDescriptor;
import org.apache.fluss.rpc.protocol.feature.ClusterFeatureLevels;
import org.apache.fluss.rpc.protocol.feature.SupportedLevelRange;
import org.apache.fluss.server.metadata.TabletServerResource;
import org.apache.fluss.server.zk.NOPErrorHandler;
import org.apache.fluss.server.zk.ZooKeeperClient;
import org.apache.fluss.server.zk.ZooKeeperExtension;
import org.apache.fluss.server.zk.data.AppliedClusterFeatures;
import org.apache.fluss.server.zk.data.BucketAssignment;
import org.apache.fluss.server.zk.data.CoordinatorAddress;
import org.apache.fluss.server.zk.data.DatabaseRegistration;
import org.apache.fluss.server.zk.data.TableAssignment;
import org.apache.fluss.server.zk.data.TabletServerRegistration;
import org.apache.fluss.server.zk.data.ZkData;
import org.apache.fluss.shaded.zookeeper3.org.apache.zookeeper.KeeperException;
import org.apache.fluss.testutils.common.AllCallbackWrapper;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import static org.apache.fluss.rpc.protocol.feature.ClusterFeature.LOG_RECORD_BATCH_VERSION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link ClusterFeatureManager}. */
class ClusterFeatureManagerTest {

    private static final String FEATURE = LOG_RECORD_BATCH_VERSION.featureName();
    private static final Map<String, SupportedLevelRange> NO_FEATURES = Collections.emptyMap();

    @RegisterExtension
    static final AllCallbackWrapper<ZooKeeperExtension> ZOO_KEEPER_EXTENSION_WRAPPER =
            new AllCallbackWrapper<>(new ZooKeeperExtension());

    private static ZooKeeperClient zkClient;

    /** The tablet servers the coordinator admitted, which {@link #registerTabletServer} adds to. */
    private final Set<Integer> admitted = new HashSet<>();

    @BeforeAll
    static void beforeAll() {
        zkClient =
                ZOO_KEEPER_EXTENSION_WRAPPER
                        .getCustomExtension()
                        .getZooKeeperClient(NOPErrorHandler.INSTANCE);
    }

    @AfterEach
    void afterEach() {
        ZOO_KEEPER_EXTENSION_WRAPPER.getCustomExtension().cleanupRoot();
    }

    @AfterAll
    static void afterAll() {
        zkClient.close();
    }

    @Test
    void testNewClusterStartsAtTheLatestLevels() throws Exception {
        int epochZkVersion = becomeLeader();

        assertThat(new ClusterFeatureManager(zkClient).initialize(epochZkVersion))
                .isEqualTo(ClusterFeatureLevels.latest());
        assertThat(zkClient.getClusterFeatureLevels().get().data())
                .containsOnly(Collections.singletonMap(FEATURE, 3).entrySet().iterator().next());
    }

    @Test
    void testClusterWithoutDatabaseStartsAtTheBaselinesWhileAnOlderTabletServerIsRegistered()
            throws Exception {
        // an upgraded cluster without databases: the latest levels would keep tablet server 1 out
        int epochZkVersion = becomeLeader();
        registerTabletServer(1, NO_FEATURES);
        registerTabletServer(2, ClusterFeatures.supportedFeatures());

        assertThat(new ClusterFeatureManager(zkClient).initialize(epochZkVersion))
                .isEqualTo(ClusterFeatureLevels.baseline());
        assertThat(zkClient.getClusterFeatureLevels().get().data()).isEmpty();
    }

    @Test
    void testClusterWithoutDatabaseStartsAtTheBaselinesWhileAnOlderCoordinatorIsRegistered()
            throws Exception {
        // a standby of an older release could take over, and tablet servers would refuse it
        int epochZkVersion = becomeLeader();
        registerCoordinator("c1", NO_FEATURES);

        assertThat(new ClusterFeatureManager(zkClient).initialize(epochZkVersion))
                .isEqualTo(ClusterFeatureLevels.baseline());
        assertThat(zkClient.getClusterFeatureLevels().get().data()).isEmpty();
    }

    @Test
    void testNewClusterStartsAtTheLatestLevelsWithUpgradedServersRegistered() throws Exception {
        int epochZkVersion = becomeLeader();
        registerCoordinator("c1", ClusterFeatures.supportedFeatures());
        registerTabletServer(1, ClusterFeatures.supportedFeatures());

        assertThat(new ClusterFeatureManager(zkClient).initialize(epochZkVersion))
                .isEqualTo(ClusterFeatureLevels.latest());
    }

    @Test
    void testUpgradedClusterStartsAtTheBaselines() throws Exception {
        // a cluster that ran a version without cluster features has databases but no levels
        zkClient.registerDatabase(
                "fluss", DatabaseRegistration.of(DatabaseDescriptor.builder().build()));
        int epochZkVersion = becomeLeader();

        assertThat(new ClusterFeatureManager(zkClient).initialize(epochZkVersion))
                .isEqualTo(ClusterFeatureLevels.baseline());
        // the levels are stored, so the cluster is not taken for a new one later
        assertThat(zkClient.getClusterFeatureLevels().get().data()).isEmpty();
    }

    @Test
    void testCoordinatorRefusesToStartAtLevelsItDoesNotSupport() {
        // a later version that supports only level 3 can't start an upgraded cluster at baseline 2
        Map<String, SupportedLevelRange> onlyLevel3 =
                Collections.singletonMap(FEATURE, new SupportedLevelRange(3, 3));
        assertThatThrownBy(
                        () ->
                                ClusterFeatureManager.checkCanStartAt(
                                        ClusterFeatureLevels.baseline(), onlyLevel3))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("does not support")
                .hasMessageContaining("upgrade it to a version that supports them first");
        ClusterFeatureManager.checkCanStartAt(ClusterFeatureLevels.latest(), onlyLevel3);
        ClusterFeatureManager.checkCanStartAt(
                ClusterFeatureLevels.baseline(), ClusterFeatures.supportedFeatures());
    }

    @Test
    void testLostLevelsAreNotStartedAgainBelowWhatServersApplied() throws Exception {
        // the node was lost after a raise, while a tablet server that applied level 3 runs
        zkClient.registerDatabase(
                "fluss", DatabaseRegistration.of(DatabaseDescriptor.builder().build()));
        zkClient.reportAppliedClusterFeatures(
                3, new AppliedClusterFeatures(1, Collections.singletonMap(FEATURE, 3)));
        int epochZkVersion = becomeLeader();

        assertThatThrownBy(() -> new ClusterFeatureManager(zkClient).initialize(epochZkVersion))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Restore the node");
        assertThat(zkClient.getClusterFeatureLevels()).isEmpty();
    }

    @Test
    void testStoredLevelsAreKeptWhenACoordinatorTakesOver() throws Exception {
        zkClient.registerDatabase(
                "fluss", DatabaseRegistration.of(DatabaseDescriptor.builder().build()));
        ClusterFeatureManager manager = new ClusterFeatureManager(zkClient);
        assertThat(manager.initialize(becomeLeader())).isEqualTo(ClusterFeatureLevels.baseline());

        // also when every database was dropped in the meantime
        zkClient.deleteDatabase("fluss");
        assertThat(manager.initialize(becomeLeader())).isEqualTo(ClusterFeatureLevels.baseline());
    }

    @Test
    void testRaiseLevelOnceEveryServerSupportsIt() throws Exception {
        int epochZkVersion = startUpgradedCluster();
        registerTabletServer(0, ClusterFeatures.supportedFeatures());
        registerTabletServer(1, ClusterFeatures.supportedFeatures());
        registerCoordinator("c0", ClusterFeatures.supportedFeatures());
        ClusterFeatureManager manager = new ClusterFeatureManager(zkClient);
        assertThat(manager.supportedLevels(admitted).level(LOG_RECORD_BATCH_VERSION)).isEqualTo(3);

        assertThat(
                        manager.update(level(3), false, null, epochZkVersion, admitted)
                                .data()
                                .level(LOG_RECORD_BATCH_VERSION))
                .isEqualTo(3);
        assertThat(ClusterFeatures.finalizedLevels(zkClient).level(LOG_RECORD_BATCH_VERSION))
                .isEqualTo(3);
        // raising to the finalized level again changes nothing
        assertThat(
                        manager.update(level(3), false, null, epochZkVersion, admitted)
                                .data()
                                .level(LOG_RECORD_BATCH_VERSION))
                .isEqualTo(3);
    }

    @Test
    void testValidateOnlyChangesNothing() throws Exception {
        int epochZkVersion = startUpgradedCluster();
        registerTabletServer(0, ClusterFeatures.supportedFeatures());
        ClusterFeatureManager manager = new ClusterFeatureManager(zkClient);

        assertThat(
                        manager.update(level(3), true, null, epochZkVersion, admitted)
                                .data()
                                .level(LOG_RECORD_BATCH_VERSION))
                .isEqualTo(3);
        assertThat(ClusterFeatures.finalizedLevels(zkClient))
                .isEqualTo(ClusterFeatureLevels.baseline());

        // and it reports the same rejection as the raise itself
        registerTabletServer(1, NO_FEATURES);
        assertThatThrownBy(() -> manager.update(level(3), true, null, epochZkVersion, admitted))
                .isInstanceOf(InvalidClusterFeatureUpdateException.class)
                .hasMessageContaining("[tablet server 1] do not support it");
    }

    @Test
    void testRaiseLevelRejectedWhileATabletServerDoesNotSupportIt() throws Exception {
        int epochZkVersion = startUpgradedCluster();
        registerTabletServer(0, ClusterFeatures.supportedFeatures());
        // a tablet server of a version without cluster features registers none
        registerTabletServer(1, NO_FEATURES);
        ClusterFeatureManager manager = new ClusterFeatureManager(zkClient);
        assertThat(manager.supportedLevels(admitted).level(LOG_RECORD_BATCH_VERSION)).isEqualTo(2);

        assertThatThrownBy(() -> manager.update(level(3), false, null, epochZkVersion, admitted))
                .isInstanceOf(InvalidClusterFeatureUpdateException.class)
                .hasMessageContaining("[tablet server 1] do not support it");
        assertThat(ClusterFeatures.finalizedLevels(zkClient))
                .isEqualTo(ClusterFeatureLevels.baseline());
    }

    @Test
    void testRaiseLevelRejectedWhileACoordinatorDoesNotSupportIt() throws Exception {
        int epochZkVersion = startUpgradedCluster();
        registerTabletServer(0, ClusterFeatures.supportedFeatures());
        registerCoordinator("c0", ClusterFeatures.supportedFeatures());
        // a standby coordinator of a version without cluster features
        registerCoordinator("c1", NO_FEATURES);
        ClusterFeatureManager manager = new ClusterFeatureManager(zkClient);

        assertThatThrownBy(() -> manager.update(level(3), false, null, epochZkVersion, admitted))
                .isInstanceOf(InvalidClusterFeatureUpdateException.class)
                .hasMessageContaining("[coordinator c1] do not support it");
        assertThat(ClusterFeatures.finalizedLevels(zkClient))
                .isEqualTo(ClusterFeatureLevels.baseline());
    }

    @Test
    void testRaiseLevelRejectedWhileATabletServerWithReplicasIsOffline() throws Exception {
        int epochZkVersion = startUpgradedCluster();
        registerTabletServer(0, ClusterFeatures.supportedFeatures());
        // server 5 holds a replica but is not registered, for example while it restarts
        zkClient.registerTableAssignment(
                1L, TableAssignment.builder().add(0, BucketAssignment.of(0, 5)).build());
        ClusterFeatureManager manager = new ClusterFeatureManager(zkClient);

        assertThatThrownBy(() -> manager.update(level(3), false, null, epochZkVersion, admitted))
                .isInstanceOf(InvalidClusterFeatureUpdateException.class)
                .hasMessageContaining("tablet servers [5] hold replicas but are offline");

        registerTabletServer(5, ClusterFeatures.supportedFeatures());
        assertThat(
                        manager.update(level(3), false, null, epochZkVersion, admitted)
                                .data()
                                .level(LOG_RECORD_BATCH_VERSION))
                .isEqualTo(3);
    }

    @Test
    void testRaiseRejectedWhileAnExitedServerIsStillAdmitted() throws Exception {
        int epochZkVersion = startUpgradedCluster();
        registerTabletServer(0, ClusterFeatures.supportedFeatures());
        // server 5 holds a replica and has just exited: its registration is gone, but the
        // coordinator has not processed that yet, so it still counts as admitted
        admitted.add(5);
        zkClient.registerTableAssignment(
                1L, TableAssignment.builder().add(0, BucketAssignment.of(0, 5)).build());
        ClusterFeatureManager manager = new ClusterFeatureManager(zkClient);

        assertThatThrownBy(() -> manager.update(level(3), false, null, epochZkVersion, admitted))
                .isInstanceOf(InvalidClusterFeatureUpdateException.class)
                .hasMessageContaining("tablet servers [5] hold replicas but are offline");
    }

    @Test
    void testTabletServerKeptOutDoesNotBlockARaise() throws Exception {
        int epochZkVersion = startUpgradedCluster();
        registerTabletServer(0, ClusterFeatures.supportedFeatures());
        // server 1 runs a version without cluster features and holds a replica, but the
        // coordinator kept it out, as it does when such a server comes back after a raise
        registerKeptOutTabletServer(1, NO_FEATURES);
        zkClient.registerTableAssignment(
                1L, TableAssignment.builder().add(0, BucketAssignment.of(0, 1)).build());
        ClusterFeatureManager manager = new ClusterFeatureManager(zkClient);

        // it serves no data, so like a broker whose registration Kafka refused, it does not count
        assertThat(manager.supportedLevels(admitted).level(LOG_RECORD_BATCH_VERSION)).isEqualTo(3);
        assertThat(
                        manager.update(level(3), false, null, epochZkVersion, admitted)
                                .data()
                                .level(LOG_RECORD_BATCH_VERSION))
                .isEqualTo(3);

        // once admitted, it counts
        admitted.add(1);
        assertThat(manager.supportedLevels(admitted).level(LOG_RECORD_BATCH_VERSION)).isEqualTo(2);
    }

    @Test
    void testFeatureEpochGoesUpWithEveryRaise() throws Exception {
        int epochZkVersion = startUpgradedCluster();
        registerTabletServer(0, ClusterFeatures.supportedFeatures());
        ClusterFeatureManager manager = new ClusterFeatureManager(zkClient);
        assertThat(manager.finalizedState().zkVersion()).isEqualTo(0);

        // validating does not change the epoch
        assertThat(manager.update(level(3), true, 0, epochZkVersion, admitted).zkVersion())
                .isEqualTo(0);
        assertThat(manager.update(level(3), false, 0, epochZkVersion, admitted).zkVersion())
                .isEqualTo(1);
        assertThat(manager.finalizedState().zkVersion()).isEqualTo(1);
        // a raise to the levels the cluster already has changes nothing
        assertThat(manager.update(level(3), false, null, epochZkVersion, admitted).zkVersion())
                .isEqualTo(1);
    }

    @Test
    void testFeatureEpochContinuesAfterTheNodeWasRestored() throws Exception {
        // the node was lost at epoch 5 and restored by hand with its epoch: the znode version
        // starts again at 0, but the epoch goes on from 5
        zkClient.registerDatabase(
                "fluss", DatabaseRegistration.of(DatabaseDescriptor.builder().build()));
        zkClient.reportAppliedClusterFeatures(0, new AppliedClusterFeatures(5, level(3)));
        int epochZkVersion = becomeLeader();
        zkClient.createClusterFeatureLevels(level(3), 5, epochZkVersion);
        registerTabletServer(0, ClusterFeatures.supportedFeatures());
        ClusterFeatureManager manager = new ClusterFeatureManager(zkClient);
        assertThat(manager.initialize(epochZkVersion)).isEqualTo(ClusterFeatureLevels.latest());
        assertThat(manager.finalizedState().zkVersion()).isEqualTo(5);
        assertThat(zkClient.getStoredClusterFeatureLevels().get().zkVersion()).isEqualTo(0);

        // restored without the epoch, the epoch would go back to the znode version: refused
        zkClient.getCuratorClient()
                .setData()
                .forPath(
                        ZkData.ClusterFeaturesZNode.path(),
                        "{\"version\":1,\"levels\":{\"log.record-batch.version\":3}}"
                                .getBytes(StandardCharsets.UTF_8));
        assertThat(manager.finalizedState().zkVersion()).isEqualTo(1);
        assertThatThrownBy(() -> manager.initialize(epochZkVersion))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("at feature epoch 1")
                .hasMessageContaining("\"epoch\":5");
    }

    @Test
    void testRaiseRejectedWhenTheNodeFellBehindATabletServer() throws Exception {
        // the node was replaced by hand without its epoch while this coordinator leads: a raise
        // would store an epoch below the one the tablet servers and their clients already saw
        int epochZkVersion = startUpgradedCluster();
        registerTabletServer(0, ClusterFeatures.supportedFeatures());
        zkClient.reportAppliedClusterFeatures(
                0, AppliedClusterFeatures.of(5, ClusterFeatureLevels.baseline()));
        ClusterFeatureManager manager = new ClusterFeatureManager(zkClient);

        for (boolean validateOnly : new boolean[] {true, false}) {
            assertThatThrownBy(
                            () ->
                                    manager.update(
                                            level(3), validateOnly, null, epochZkVersion, admitted))
                    .isInstanceOf(InvalidClusterFeatureUpdateException.class)
                    .hasMessageContaining("at feature epoch 0")
                    .hasMessageContaining("\"epoch\":5");
        }
        assertThat(manager.finalizedState().data()).isEqualTo(ClusterFeatureLevels.baseline());
        assertThat(manager.finalizedState().zkVersion()).isEqualTo(0);

        // once the node carries the epoch again, the raise goes on from it
        zkClient.updateClusterFeatureLevels(Collections.emptyMap(), 5, 0, epochZkVersion);
        assertThat(manager.update(level(3), false, null, epochZkVersion, admitted).zkVersion())
                .isEqualTo(6);
    }

    @Test
    void testUnreadableProgressDoesNotKeepACoordinatorFromLeading() throws Exception {
        // tablet server 1 reported something this coordinator can't read
        int epochZkVersion = startUpgradedCluster();
        registerTabletServer(0, ClusterFeatures.supportedFeatures());
        registerTabletServer(1, ClusterFeatures.supportedFeatures());
        zkClient.reportAppliedClusterFeatures(
                0, AppliedClusterFeatures.of(0, ClusterFeatureLevels.baseline()));
        reportUnreadableAppliedClusterFeatures(1);
        ClusterFeatureManager manager = new ClusterFeatureManager(zkClient);

        assertThat(manager.initialize(epochZkVersion)).isEqualTo(ClusterFeatureLevels.baseline());
        assertThat(manager.update(level(3), false, null, epochZkVersion, admitted).zkVersion())
                .isEqualTo(1);

        // the servers whose progress can be read are still compared with the stored levels
        zkClient.reportAppliedClusterFeatures(0, new AppliedClusterFeatures(5, level(3)));
        assertThatThrownBy(() -> manager.initialize(epochZkVersion))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("\"epoch\":5");
    }

    @Test
    void testLostLevelsAreNotStartedAgainWhileProgressIsUnreadable() throws Exception {
        // without stored levels, what the server applied decides whether it is safe to start again
        zkClient.registerDatabase(
                "fluss", DatabaseRegistration.of(DatabaseDescriptor.builder().build()));
        reportUnreadableAppliedClusterFeatures(1);
        int epochZkVersion = becomeLeader();

        assertThatThrownBy(() -> new ClusterFeatureManager(zkClient).initialize(epochZkVersion))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("tablet servers [1] applied can't be read");
        assertThat(zkClient.getClusterFeatureLevels()).isEmpty();
    }

    @Test
    void testRaiseRejectedWhenTheFeatureEpochChanged() throws Exception {
        int epochZkVersion = startUpgradedCluster();
        registerTabletServer(0, ClusterFeatures.supportedFeatures());
        ClusterFeatureManager manager = new ClusterFeatureManager(zkClient);
        int describedEpoch = manager.finalizedState().zkVersion();
        // the stored levels are written again after the operator described them
        zkClient.updateClusterFeatureLevels(
                Collections.emptyMap(), describedEpoch + 1, describedEpoch, epochZkVersion);

        assertThatThrownBy(
                        () ->
                                manager.update(
                                        level(3), true, describedEpoch, epochZkVersion, admitted))
                .isInstanceOf(InvalidClusterFeatureUpdateException.class)
                .hasMessageContaining("the feature epoch is 1, not the expected 0");
        assertThatThrownBy(
                        () ->
                                manager.update(
                                        level(3), false, describedEpoch, epochZkVersion, admitted))
                .isInstanceOf(InvalidClusterFeatureUpdateException.class);
        assertThat(ClusterFeatures.finalizedLevels(zkClient))
                .isEqualTo(ClusterFeatureLevels.baseline());

        // after describing again, the raise goes through
        int currentEpoch = manager.finalizedState().zkVersion();
        assertThat(
                        manager.update(level(3), false, currentEpoch, epochZkVersion, admitted)
                                .zkVersion())
                .isEqualTo(currentEpoch + 1);
        // and a retry with the old epoch succeeds, because the cluster already has those levels
        assertThat(
                        manager.update(level(3), false, currentEpoch, epochZkVersion, admitted)
                                .zkVersion())
                .isEqualTo(currentEpoch + 1);
    }

    @Test
    void testInvalidUpdatesAreRejected() throws Exception {
        int epochZkVersion = startUpgradedCluster();
        registerTabletServer(0, ClusterFeatures.supportedFeatures());
        ClusterFeatureManager manager = new ClusterFeatureManager(zkClient);

        assertThatThrownBy(() -> manager.update(level(4), false, null, epochZkVersion, admitted))
                .isInstanceOf(InvalidClusterFeatureUpdateException.class)
                .hasMessageContaining("supports levels [2, 3]");
        assertThatThrownBy(
                        () ->
                                manager.update(
                                        Collections.singletonMap("no.such-feature", 1),
                                        false,
                                        null,
                                        epochZkVersion,
                                        admitted))
                .isInstanceOf(InvalidClusterFeatureUpdateException.class)
                .hasMessageContaining("Unknown cluster feature 'no.such-feature'");

        // a level is never lowered
        manager.update(level(3), false, null, epochZkVersion, admitted);
        assertThatThrownBy(() -> manager.update(level(2), false, null, epochZkVersion, admitted))
                .isInstanceOf(InvalidClusterFeatureUpdateException.class)
                .hasMessageContaining("Cannot lower cluster feature");
        assertThat(ClusterFeatures.finalizedLevels(zkClient).level(LOG_RECORD_BATCH_VERSION))
                .isEqualTo(3);
    }

    @Test
    void testCoordinatorThatLostLeadershipCannotChangeTheLevels() throws Exception {
        int staleEpochZkVersion = startUpgradedCluster();
        registerTabletServer(0, ClusterFeatures.supportedFeatures());
        ClusterFeatureManager manager = new ClusterFeatureManager(zkClient);
        // another coordinator takes leadership
        becomeLeader();

        assertThatThrownBy(
                        () -> manager.update(level(3), false, null, staleEpochZkVersion, admitted))
                .isInstanceOf(NotCoordinatorLeaderException.class);
        assertThat(ClusterFeatures.finalizedLevels(zkClient))
                .isEqualTo(ClusterFeatureLevels.baseline());
    }

    @Test
    void testWriteBasedOnAnOlderReadFails() throws Exception {
        int epochZkVersion = startUpgradedCluster();
        int readVersion = zkClient.getClusterFeatureLevels().get().zkVersion();
        zkClient.updateClusterFeatureLevels(level(3), readVersion + 1, readVersion, epochZkVersion);

        // a writer that still holds the older read must not put the lower levels back
        assertThatThrownBy(
                        () ->
                                zkClient.updateClusterFeatureLevels(
                                        Collections.emptyMap(),
                                        readVersion + 1,
                                        readVersion,
                                        epochZkVersion))
                .isInstanceOf(KeeperException.BadVersionException.class);
        assertThat(zkClient.getClusterFeatureLevels().get().data()).containsEntry(FEATURE, 3);
    }

    /** Stores the baseline levels like an upgraded cluster and returns the epoch zk version. */
    private static int startUpgradedCluster() throws Exception {
        zkClient.registerDatabase(
                "fluss", DatabaseRegistration.of(DatabaseDescriptor.builder().build()));
        int epochZkVersion = becomeLeader();
        new ClusterFeatureManager(zkClient).initialize(epochZkVersion);
        return epochZkVersion;
    }

    /** Takes coordinator leadership and returns the zk version of the coordinator epoch. */
    private static int becomeLeader() throws Exception {
        return zkClient.fenceBecomeCoordinatorLeader("c0").getCoordinatorEpochZkVersion();
    }

    private static Map<String, Integer> level(int level) {
        return Collections.singletonMap(FEATURE, level);
    }

    private static void registerCoordinator(
            String id, Map<String, SupportedLevelRange> supportedFeatures) throws Exception {
        zkClient.registerCoordinatorServer(
                new CoordinatorAddress(
                        id,
                        Endpoint.fromListenersString("CLIENT://localhost:9123"),
                        supportedFeatures));
    }

    private static void reportUnreadableAppliedClusterFeatures(int serverId) throws Exception {
        zkClient.getCuratorClient()
                .create()
                .creatingParentsIfNeeded()
                .forPath(
                        ZkData.TabletServerFeatureProgressZNode.path(serverId),
                        "not-json{".getBytes(StandardCharsets.UTF_8));
    }

    /** Registers a tablet server that the coordinator admitted. */
    private void registerTabletServer(
            int serverId, Map<String, SupportedLevelRange> supportedFeatures) throws Exception {
        registerKeptOutTabletServer(serverId, supportedFeatures);
        admitted.add(serverId);
    }

    /** Registers a tablet server that the coordinator did not admit. */
    private static void registerKeptOutTabletServer(
            int serverId, Map<String, SupportedLevelRange> supportedFeatures) throws Exception {
        zkClient.registerTabletServer(
                serverId,
                new TabletServerRegistration(
                        null,
                        Endpoint.fromListenersString("CLIENT://localhost:" + (9120 + serverId)),
                        System.currentTimeMillis(),
                        TabletServerResource.unknown(),
                        supportedFeatures));
    }
}
