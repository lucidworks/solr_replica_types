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
import org.apache.solr.client.solrj.request.SolrQuery;
import org.apache.solr.client.solrj.response.QueryResponse;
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
  public void testLeaderlessReplicasReachActiveAndServeQueries() throws Exception {
    // F3-PR2: Leaderless shard replicas should reach ACTIVE and serve queries (empty index for
    // now, storage hydration in S1)
    String collName = LEADERLESS_COLLECTION + "_active";
    CollectionAdminRequest.createCollection(collName, "conf", 1, 0, 0, 2)
        .processAndWait(cluster.getSolrClient(), DEFAULT_TIMEOUT);

    // Verify collection was created and replicas are ACTIVE
    DocCollection collection = cluster.getZkStateReader().getClusterState().getCollection(collName);
    assertNotNull("Collection should exist", collection);
    assertEquals("Should have 1 shard", 1, collection.getSlices().size());

    Slice shard = collection.getSlice("shard1");
    assertNotNull("Shard should exist", shard);
    assertNull("Shard should have no leader", shard.getLeader());

    assertEquals("Should have 2 replicas", 2, shard.getReplicas().size());
    for (Replica replica : shard.getReplicas()) {
      assertEquals("All replicas should be PULL", Replica.Type.PULL, replica.getType());
      assertEquals(
          "Leaderless PULL replica should reach ACTIVE", Replica.State.ACTIVE, replica.getState());
    }

    // Verify queries work (empty index until S1 storage hydration)
    CloudSolrClient client = cluster.getSolrClient();
    QueryResponse response = client.query(collName, new SolrQuery("*:*"));
    assertNotNull("Query response should not be null", response);
    assertEquals(
        "Leaderless shard should serve queries (empty index)",
        0,
        response.getResults().getNumFound());
  }

  @Test
  public void testCreatePullOnlyCollection() throws Exception {
    // Create a collection with only PULL replicas (zero leader-eligible replicas)
    String asyncId =
        CollectionAdminRequest.createCollection(LEADERLESS_COLLECTION, "conf", 1, 0, 0, 2)
            .processAsync(cluster.getSolrClient());

    // Wait for the async request to complete
    CollectionAdminRequest.RequestStatus requestStatus =
        CollectionAdminRequest.requestStatus(asyncId);
    RequestStatusState state =
        waitForAsyncRequestCompletion(requestStatus, cluster.getSolrClient(), 30);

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
    // Create leaderless collection
    String collName = LEADERLESS_COLLECTION + "_write";
    CollectionAdminRequest.createCollection(collName, "conf", 1, 0, 0, 2)
        .processAndWait(cluster.getSolrClient(), DEFAULT_TIMEOUT);

    // Attempt to write to the leaderless shard; should get FORBIDDEN promptly (not a timeout)
    CloudSolrClient client = cluster.getSolrClient();
    SolrInputDocument doc = new SolrInputDocument();
    doc.addField("id", "1");
    doc.addField("text", "test");

    SolrException thrown =
        expectThrows(
            SolrException.class,
            () -> {
              client.add(collName, doc);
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
  public void testDeleteByQueryOnLeaderlessShardRejected() throws Exception {
    // F3-PR2: DBQ should be rejected promptly, not timeout
    String collName = LEADERLESS_COLLECTION + "_dbq";
    CollectionAdminRequest.createCollection(collName, "conf", 1, 0, 0, 1)
        .processAndWait(cluster.getSolrClient(), DEFAULT_TIMEOUT);

    CloudSolrClient client = cluster.getSolrClient();

    SolrException thrown =
        expectThrows(
            SolrException.class,
            () -> {
              client.deleteByQuery(collName, "*:*");
            });

    assertEquals(
        "Delete-by-query should be rejected with FORBIDDEN",
        SolrException.ErrorCode.FORBIDDEN.code,
        thrown.code());
    assertTrue(
        "Error message should mention delete-by-query and no leader-eligible replicas",
        thrown.getMessage().contains("delete-by-query")
            || thrown.getMessage().contains("no leader-eligible replicas"));
  }

  @Test
  public void testCommitOnLeaderlessShardIsNoOp() throws Exception {
    // F3-PR2: commit should be a no-op (not timeout or error)
    String collName = LEADERLESS_COLLECTION + "_commit";
    CollectionAdminRequest.createCollection(collName, "conf", 1, 0, 0, 1)
        .processAndWait(cluster.getSolrClient(), DEFAULT_TIMEOUT);

    CloudSolrClient client = cluster.getSolrClient();
    // Commit should succeed silently (no-op on leaderless shard)
    client.commit(collName);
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
