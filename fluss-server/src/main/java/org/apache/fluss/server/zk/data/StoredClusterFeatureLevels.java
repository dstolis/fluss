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

package org.apache.fluss.server.zk.data;

import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.core.JsonGenerator;
import org.apache.fluss.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.fluss.utils.json.JsonDeserializer;
import org.apache.fluss.utils.json.JsonSerializer;

import java.io.IOException;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * Cluster feature levels as they are kept in the {@code /cluster/features} znode and in the file of
 * applied levels of a tablet server: a map of feature name to level, with only the features above
 * their baseline, and the feature epoch of the levels.
 *
 * <p>The epoch is kept in the content rather than taken from the znode version, so it never goes
 * down: a znode that was lost and created again starts at version 0, but its content can carry the
 * epoch the cluster had. Content without an epoch, for example a node an operator wrote by hand,
 * has {@link #NO_EPOCH}, and readers fall back to the znode version.
 */
public final class StoredClusterFeatureLevels {

    /** The epoch of content that does not carry one. */
    public static final int NO_EPOCH = -1;

    private final Map<String, Integer> levels;
    private final int epoch;

    public StoredClusterFeatureLevels(Map<String, Integer> levels, int epoch) {
        this.levels = Collections.unmodifiableMap(new TreeMap<>(levels));
        this.epoch = epoch;
    }

    /** The level of every feature above its baseline, by feature name. */
    public Map<String, Integer> levels() {
        return levels;
    }

    /** The feature epoch of the levels, or {@link #NO_EPOCH} if the content carries none. */
    public int epoch() {
        return epoch;
    }

    /** The epoch of these levels, or the given znode version if the content carries none. */
    public int epochOr(int zkVersion) {
        return epoch == NO_EPOCH ? zkVersion : epoch;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        StoredClusterFeatureLevels that = (StoredClusterFeatureLevels) o;
        return epoch == that.epoch && levels.equals(that.levels);
    }

    @Override
    public int hashCode() {
        return Objects.hash(levels, epoch);
    }

    @Override
    public String toString() {
        return "StoredClusterFeatureLevels{levels=" + levels + ", epoch=" + epoch + '}';
    }

    /** Json serializer and deserializer for {@link StoredClusterFeatureLevels}. */
    public static final class Serde
            implements JsonSerializer<StoredClusterFeatureLevels>,
                    JsonDeserializer<StoredClusterFeatureLevels> {

        public static final Serde INSTANCE = new Serde();

        private static final String VERSION_KEY = "version";
        private static final String EPOCH = "epoch";
        private static final int VERSION = 1;

        @Override
        public void serialize(StoredClusterFeatureLevels stored, JsonGenerator generator)
                throws IOException {
            generator.writeStartObject();
            generator.writeNumberField(VERSION_KEY, VERSION);
            if (stored.epoch != NO_EPOCH) {
                generator.writeNumberField(EPOCH, stored.epoch);
            }
            ClusterFeatureLevelsJsonSerde.writeLevelsField(stored.levels, generator);
            generator.writeEndObject();
        }

        @Override
        public StoredClusterFeatureLevels deserialize(JsonNode node) {
            int epoch = NO_EPOCH;
            JsonNode epochNode = node.get(EPOCH);
            if (epochNode != null) {
                if (!epochNode.isInt() || epochNode.asInt() < 0) {
                    throw new IllegalArgumentException(
                            "the \"" + EPOCH + "\" is not a number of at least 0");
                }
                epoch = epochNode.asInt();
            }
            return new StoredClusterFeatureLevels(
                    ClusterFeatureLevelsJsonSerde.readLevelsField(node), epoch);
        }
    }
}
