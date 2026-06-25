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
package org.apache.solr.handler;

import static org.apache.solr.common.params.CommonParams.JAVABIN;
import static org.apache.solr.handler.ReplicationHandler.CMD_GET_FILE_LIST;
import static org.apache.solr.handler.ReplicationHandler.CMD_INDEX_VERSION;
import static org.apache.solr.handler.ReplicationHandler.COMMAND;
import static org.apache.solr.handler.admin.api.ReplicationAPIBase.GENERATION;

import java.io.IOException;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.client.solrj.jetty.HttpJettySolrClient;
import org.apache.solr.client.solrj.request.GenericSolrRequest;
import org.apache.solr.cloud.CloudDescriptor;
import org.apache.solr.cloud.ZkController;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.common.params.CommonParams;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.core.SolrCore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * HydrationSource implementation that pulls from the shard leader. Reproduces the existing
 * TLOG/PULL replica behavior: discover the leader via ZK, validate its state, and fetch metadata
 * via ReplicationHandler HTTP calls.
 *
 * @since solr 10.0
 */
public class LeaderHydrationSource implements HydrationSource {
  private static final Logger log = LoggerFactory.getLogger(LeaderHydrationSource.class);

  private final SolrCore solrCore;
  private final HttpJettySolrClient solrClient;
  private final IndexFetcher indexFetcher; // back-reference to call setLeaderCoreUrl

  // Leader state (refreshed by resolveSourceLocation)
  private String leaderBaseUrl;
  private String leaderCoreName;

  /**
   * Constructs a leader hydration source.
   *
   * @param solrCore the core being replicated
   * @param solrClient the HTTP client for talking to the leader
   * @param indexFetcher back-reference to IndexFetcher (for setLeaderCoreUrl)
   */
  public LeaderHydrationSource(
      SolrCore solrCore, HttpJettySolrClient solrClient, IndexFetcher indexFetcher) {
    this.solrCore = solrCore;
    this.solrClient = solrClient;
    this.indexFetcher = indexFetcher;
  }

  @Override
  public IndexFetcher.IndexFetchResult resolveSourceLocation()
      throws IOException, InterruptedException {
    // Corresponds to IndexFetcher lines 427-461: getLeaderReplica + setLeaderCoreUrl.
    // Note: getLeaderReplica() (getLeaderRetry) may throw SolrException(SERVICE_UNAVAILABLE) when
    // no leader is registered / it times out; that is allowed to propagate, matching the original
    // behavior (the caller does NOT map it to an IndexFetchResult).
    assert !solrCore.isClosed() : "Replication should be stopped before closing the core";
    Replica replica = getLeaderReplica();
    CloudDescriptor cd = solrCore.getCoreDescriptor().getCloudDescriptor();

    // Validate we're not the leader
    if (cd.getCoreNodeName().equals(replica.getName())) {
      return IndexFetcher.IndexFetchResult.EXPECTING_NON_LEADER;
    }

    // Validate leader is active
    if (replica.getState() != Replica.State.ACTIVE) {
      if (log.isInfoEnabled()) {
        log.info(
            "Replica {} is leader but it's state is {}, skipping replication",
            replica.getName(),
            replica.getState());
      }
      return IndexFetcher.IndexFetchResult.LEADER_IS_NOT_ACTIVE;
    }

    // Validate leader node is live
    if (!solrCore
        .getCoreContainer()
        .getZkController()
        .getClusterState()
        .liveNodesContain(replica.getNodeName())) {
      if (log.isInfoEnabled()) {
        log.info(
            "Replica {} is leader but it's not hosted on a live node, skipping replication",
            replica.getName());
      }
      return IndexFetcher.IndexFetchResult.LEADER_IS_NOT_ACTIVE;
    }

    // Update leader URL if changed (via IndexFetcher.setLeaderCoreUrl)
    String currentLeaderUrl = indexFetcher.getLeaderCoreUrl();
    if (!replica.getCoreUrl().equals(currentLeaderUrl)) {
      indexFetcher.setLeaderCoreUrl(replica.getCoreUrl());
      log.info("Updated leaderUrl to {}", replica.getCoreUrl());
      // TODO: Do we need to set forceReplication = true?
      // Update our cached base/core names (mirrors IndexFetcher behavior at ~323-324)
      this.leaderBaseUrl = indexFetcher.getLeaderBaseUrl();
      this.leaderCoreName = indexFetcher.getLeaderCoreName();
    } else {
      log.debug("leaderUrl didn't change");
      // Ensure our cached values are initialized
      this.leaderBaseUrl = indexFetcher.getLeaderBaseUrl();
      this.leaderCoreName = indexFetcher.getLeaderCoreName();
    }
    return null;
  }

  @Override
  public NamedList<Object> getLatestVersion() throws IOException {
    // Corresponds to IndexFetcher.getLatestVersion() lines 351-361
    ModifiableSolrParams params = new ModifiableSolrParams();
    params.set(COMMAND, CMD_INDEX_VERSION);
    params.set(CommonParams.WT, JAVABIN);
    var req = createReplicationHandlerRequest(params);
    try {
      return solrClient.requestWithBaseUrl(leaderBaseUrl, req, leaderCoreName);
    } catch (SolrServerException e) {
      throw new SolrException(SolrException.ErrorCode.SERVER_ERROR, e.getMessage(), e);
    }
  }

  @Override
  public NamedList<Object> getFileListForGeneration(long generation) throws IOException {
    // Corresponds to IndexFetcher.fetchFileList(gen) lines 368-389 (the get_file_list call)
    ModifiableSolrParams params = new ModifiableSolrParams();
    params.set(COMMAND, CMD_GET_FILE_LIST);
    params.set(GENERATION, String.valueOf(generation));
    params.set(CommonParams.WT, JAVABIN);
    var req = createReplicationHandlerRequest(params);
    try {
      return solrClient.requestWithBaseUrl(leaderBaseUrl, req, leaderCoreName);
    } catch (SolrServerException e) {
      throw new IOException(e);
    }
  }

  @Override
  public void close() throws IOException {
    // No-op: IndexFetcher owns the solrClient lifecycle (closed in destroy())
    // A future storage source might close object-storage clients here
  }

  // --- Private helpers (mirror IndexFetcher patterns) ---

  private Replica getLeaderReplica() throws InterruptedException {
    // Corresponds to IndexFetcher.getLeaderReplica() lines 778-784
    ZkController zkController = solrCore.getCoreContainer().getZkController();
    CloudDescriptor cd = solrCore.getCoreDescriptor().getCloudDescriptor();
    Replica leaderReplica =
        zkController.getZkStateReader().getLeaderRetry(cd.getCollectionName(), cd.getShardId());
    return leaderReplica;
  }

  private GenericSolrRequest createReplicationHandlerRequest(SolrParams solrParams) {
    // Corresponds to IndexFetcher.createReplicationHandlerRequest() lines 341-348
    return new GenericSolrRequest(
            SolrRequest.METHOD.GET,
            ReplicationHandler.PATH,
            SolrRequest.SolrRequestType.ADMIN,
            solrParams)
        .setRequiresCollection(true);
  }
}
