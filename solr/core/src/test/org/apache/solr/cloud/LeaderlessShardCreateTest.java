/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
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
package org.apache.solr.cloud;

import java.io.IOException;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.client.solrj.impl.CloudSolrClient;
import org.apache.solr.client.solrj.request.CollectionAdminRequest;
import org.apache.solr.client.solrj.response.RequestStatusState;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.cloud.DocCollection;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.common.cloud.Slice;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * Tests creating leaderless shards (shards with zero leader-eligible replicas, e.g., PULL-only) and
 * verifies writes are promptly rejected with FORBIDDEN.
 */
public class LeaderlessShardCreateTest extends SolrCloudTestCase {

  private static final String LEADERLESS_COLLECTION = "leaderless_coll";
  private static final String NORMAL_COLLECTION = "normal_coll";
  private static final String ZERO_REPLICA_COLLECTION = "zero_replica_coll";

  @BeforeClass
  public static void setupCluster() throws Exception {
    configureCluster(2).addConfig("conf", configset("cloud-minimal")).configure();
  }

  @Test
  public void testCreatePullOnlyCollection() throws Exception {
    // Create a collection with only PULL replicas (zero leader-eligible replicas)
    // Use async + poll cluster state to avoid blocking on ACTIVE (replicas won't reach ACTIVE
    // until F3-PR2)
    String asyncId =
        CollectionAdminRequest.createCollection(LEADERLESS_COLLECTION, "conf", 1, 0, 0, 2)
            .processAsync(cluster.getSolrClient());

    // Wait for the async request to complete
    CollectionAdminRequest.RequestStatus requestStatus =
        CollectionAdminRequest.requestStatus(asyncId);
    RequestStatusState state =
        waitForAsyncRequestCompletion(requestStatus, cluster.getSolrClient(), 30);

    // The request may complete but replicas won't reach ACTIVE (that's F3-PR2).
    // We just need to confirm the collection was created.
    assertEquals("Collection creation should complete", RequestStatusState.COMPLETED, state);

    // Verify the collection exists with 2 PULL replicas and no leader
    DocCollection collection =
        cluster.getZkStateReader().getClusterState().getCollection(LEADERLESS_COLLECTION);
    assertNotNull("Collection should exist", collection);
    assertEquals("Should have 1 shard", 1, collection.getSlices().size());

    Slice shard = collection.getSlice("shard1");
    assertNotNull("Shard should exist", shard);
    assertNull("Shard should have no leader", shard.getLeader());

    assertEquals("Should have 2 replicas", 2, shard.getReplicas().size());
    for (Replica replica : shard.getReplicas()) {
      assertEquals("All replicas should be PULL", Replica.Type.PULL, replica.getType());
    }
  }

  @Test
  public void testWriteToLeaderlessShardRejectedWithForbidden() throws Exception {
    // Create leaderless collection (async, don't wait for ACTIVE)
    String asyncId =
        CollectionAdminRequest.createCollection(
                LEADERLESS_COLLECTION + "_write", "conf", 1, 0, 0, 2)
            .processAsync(cluster.getSolrClient());

    CollectionAdminRequest.RequestStatus requestStatus =
        CollectionAdminRequest.requestStatus(asyncId);
    RequestStatusState writeState =
        waitForAsyncRequestCompletion(requestStatus, cluster.getSolrClient(), 30);

    // Attempt to write to the leaderless shard; should get FORBIDDEN promptly (not a timeout)
    CloudSolrClient client = cluster.getSolrClient();
    SolrInputDocument doc = new SolrInputDocument();
    doc.addField("id", "1");
    doc.addField("text", "test");

    SolrException thrown =
        expectThrows(
            SolrException.class,
            () -> {
              client.add(LEADERLESS_COLLECTION + "_write", doc);
            });

    assertEquals(
        "Write should be rejected with FORBIDDEN",
        SolrException.ErrorCode.FORBIDDEN.code,
        thrown.code());
    assertTrue(
        "Error message should mention leaderless/no leader-eligible replicas",
        thrown.getMessage().contains("no leader-eligible replicas"));
  }

  @Test
  public void testNormalCollectionStillWorks() throws Exception {
    // Regression: normal collection with leader-eligible replicas should still work
    CollectionAdminRequest.createCollection(NORMAL_COLLECTION, "conf", 1, 1)
        .processAndWait(cluster.getSolrClient(), DEFAULT_TIMEOUT);

    DocCollection collection =
        cluster.getZkStateReader().getClusterState().getCollection(NORMAL_COLLECTION);
    Slice shard = collection.getSlice("shard1");
    assertNotNull("Normal shard should have a leader", shard.getLeader());

    // Write should succeed
    CloudSolrClient client = cluster.getSolrClient();
    SolrInputDocument doc = new SolrInputDocument();
    doc.addField("id", "2");
    doc.addField("text", "normal write");
    client.add(NORMAL_COLLECTION, doc);
    client.commit(NORMAL_COLLECTION);
  }

  @Test
  public void testZeroReplicaCollectionRejected() throws Exception {
    // Verify that creating a collection with 0 total replicas is still rejected
    SolrException thrown =
        expectThrows(
            SolrException.class,
            () -> {
              CollectionAdminRequest.createCollection(ZERO_REPLICA_COLLECTION, "conf", 1, 0, 0, 0)
                  .process(cluster.getSolrClient());
            });

    assertEquals(
        "Should be rejected as BAD_REQUEST",
        SolrException.ErrorCode.BAD_REQUEST.code,
        thrown.code());
    assertTrue(
        "Error message should mention at least one replica",
        thrown.getMessage().contains("at least one replica"));
  }

  private RequestStatusState waitForAsyncRequestCompletion(
      CollectionAdminRequest.RequestStatus requestStatus, SolrClient client, int timeoutSeconds)
      throws SolrServerException, IOException, InterruptedException {
    long startTime = System.nanoTime();
    long timeoutNanos = timeoutSeconds * 1_000_000_000L;

    while (System.nanoTime() - startTime < timeoutNanos) {
      RequestStatusState state = requestStatus.process(client).getRequestStatus();
      if (state == RequestStatusState.COMPLETED || state == RequestStatusState.FAILED) {
        return state;
      }
      Thread.sleep(200);
    }
    throw new AssertionError(
        "Async request did not complete within " + timeoutSeconds + " seconds");
  }
}
