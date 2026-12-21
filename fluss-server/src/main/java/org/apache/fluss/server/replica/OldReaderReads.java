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

import org.apache.fluss.exception.UnsupportedVersionException;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.record.LogRecordBatchConverter;
import org.apache.fluss.record.LogRecords;
import org.apache.fluss.rpc.entity.FetchLogResultForBucket;
import org.apache.fluss.server.log.FetchParams;
import org.apache.fluss.server.log.remote.RemoteLogCompatCopies;
import org.apache.fluss.server.log.remote.RemoteLogManager;
import org.apache.fluss.utils.clock.Clock;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;

/**
 * Prepares the reads of readers whose {@code FETCH_LOG} version can't read every log record batch
 * format this release stores, such as a client or a follower that reads batches only up to magic
 * V2.
 *
 * <p>The batches that are returned decide, not the level of {@code log.record-batch.version} this
 * server has applied. A server can hold batches above its applied level: a leader that took over
 * before it applied a raise holds the batches the old leader accepted, and remote segments outlive
 * the leader that uploaded them. So every read for such a reader checks the magic of the batches it
 * returns:
 *
 * <ul>
 *   <li>A client gets the batches above its magic rewritten as V2, see {@link
 *       LogRecordBatchConverter}. Batches it can read are returned as stored.
 *   <li>A follower is refused with {@code UNSUPPORTED_VERSION}, as replicas must copy the original
 *       batches. It stays out of the ISR until it is upgraded.
 *   <li>Remote segments are handed out as stored while the client can read them, judged by the
 *       highest batch magic recorded for each segment, see {@link OldReaderRemoteFetcher}.
 * </ul>
 *
 * <p>Readers of the latest format skip all of this, so the check costs nothing for them.
 */
final class OldReaderReads implements Closeable {

    private static final Logger LOG = LoggerFactory.getLogger(OldReaderReads.class);

    /** The minimum time between two logged refusals of followers. */
    private static final long FOLLOWER_REFUSAL_LOG_INTERVAL_MS = 60_000L;

    private final OldReaderRemoteFetcher remoteFetcher;
    private final Clock clock;

    /** When a refused follower fetch was last logged. */
    private volatile long lastFollowerRefusalLogMs = Long.MIN_VALUE / 2;

    OldReaderReads(RemoteLogManager remoteLogManager, Clock clock) {
        this.remoteFetcher =
                new OldReaderRemoteFetcher(remoteLogManager, new RemoteLogCompatCopies());
        this.clock = clock;
    }

    /**
     * Returns the local batches to hand to the reader: as stored if it can read all of them,
     * otherwise converted for a client.
     *
     * @throws UnsupportedVersionException if the reader is a follower that can't read the batches
     */
    LogRecords local(FetchParams fetchParams, TableBucket tb, LogRecords records) {
        if (!fetchParams.readerCannotReadEveryFormat()) {
            return records;
        }
        byte readerMaxMagic = fetchParams.readerMaxBatchMagic();
        if (fetchParams.isFromFollower()) {
            if (LogRecordBatchConverter.containsMagicAbove(records, readerMaxMagic)) {
                throw refuseFollower(fetchParams, tb);
            }
            return records;
        }
        return LogRecordBatchConverter.convert(records, readerMaxMagic);
    }

    /**
     * Returns the remote fetch result to hand to a client: the segments as stored if it can read
     * them, otherwise a readable copy or the converted batches, see {@link
     * OldReaderRemoteFetcher#fetch}.
     */
    FetchLogResultForBucket remote(
            Replica replica,
            FetchLogResultForBucket result,
            int maxBytes,
            FetchParams fetchParams) {
        if (!fetchParams.readerCannotReadEveryFormat() || fetchParams.isFromFollower()) {
            return result;
        }
        return remoteFetcher.fetch(replica, result, maxBytes, fetchParams);
    }

    @Override
    public void close() {
        remoteFetcher.close();
    }

    private UnsupportedVersionException refuseFollower(FetchParams fetchParams, TableBucket tb) {
        UnsupportedVersionException error =
                new UnsupportedVersionException(
                        String.format(
                                "Follower %s reads log record batches up to magic %s, but %s "
                                        + "holds newer batches. Upgrade the follower.",
                                fetchParams.replicaId(), fetchParams.readerMaxBatchMagic(), tb));
        // the follower retries at once, so only log the first refusal of every interval
        long now = clock.milliseconds();
        if (now - lastFollowerRefusalLogMs >= FOLLOWER_REFUSAL_LOG_INTERVAL_MS) {
            lastFollowerRefusalLogMs = now;
            LOG.warn(
                    "Refusing fetches of followers that can't read the stored batches, logged at "
                            + "most once a minute: {}",
                    error.getMessage());
        } else {
            LOG.debug("Refusing a fetch: {}", error.getMessage());
        }
        return error;
    }
}
