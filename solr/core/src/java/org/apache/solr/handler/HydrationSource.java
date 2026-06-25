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

import java.io.IOException;
import org.apache.solr.common.util.NamedList;

/**
 * Abstraction for the source from which a TLOG/PULL/STORAGE replica hydrates its index. Today
 * (TLOG/PULL) the source is the shard leader; future STORAGE replicas will fetch from object
 * storage.
 *
 * <p>This interface covers source-location resolution, metadata queries, and file-byte fetching.
 *
 * @since solr 10.0
 */
public interface HydrationSource extends AutoCloseable {

  /**
   * Resolves the source location (and any credentials/endpoints needed for subsequent calls). For
   * leader-based replication this means: discover the shard leader via ZK, validate it is active
   * and live, and update the leader URL if it has changed.
   *
   * <p>Matches IndexFetcher behavior at lines ~427-461, 778-784 (getLeaderReplica +
   * setLeaderCoreUrl + validation).
   *
   * <p>If a validation check indicates the fetch should be short-circuited (e.g., this core is
   * itself the leader, or the leader is not active/live), this returns a non-null {@link
   * IndexFetcher.IndexFetchResult} that the caller must return immediately. If resolution succeeds
   * and the fetch should proceed, this returns {@code null}. Errors that should abort the fetch
   * (e.g., no leader registered / leader-retry timeout) are propagated as exceptions, matching the
   * original behavior.
   *
   * @return a non-null {@link IndexFetcher.IndexFetchResult} to short-circuit the fetch, or {@code
   *     null} to proceed
   * @throws IOException if source resolution fails
   * @throws InterruptedException if the operation is interrupted
   */
  IndexFetcher.IndexFetchResult resolveSourceLocation() throws IOException, InterruptedException;

  /**
   * Returns the latest commit version and generation available at the source.
   *
   * <p>Matches IndexFetcher.getLatestVersion() ~351-361 (the "indexversion" command).
   *
   * @return a NamedList containing "indexversion" (Long) and "generation" (Long)
   * @throws IOException if the request fails
   */
  NamedList<Object> getLatestVersion() throws IOException;

  /**
   * Returns the file list for the given index generation.
   *
   * <p>Matches the "get_file_list" call inside IndexFetcher.fetchFileList(gen) ~368-389.
   *
   * @param generation the index generation to fetch files for
   * @return a NamedList containing "filelist" (list of file maps) and "confFiles" (list of conf
   *     file maps)
   * @throws IOException if the request fails
   */
  NamedList<Object> getFileListForGeneration(long generation) throws IOException;

  /**
   * Opens an input stream to fetch the bytes of a specific file at the given generation.
   *
   * <p>Matches IndexFetcher.FileFetcher.getStream() ~1769-1820. The returned stream is positioned
   * at the requested offset (for resume), may be compressed (depending on the source's compression
   * config), and optionally includes checksums.
   *
   * @param fileName the name of the file to fetch
   * @param generation the index generation
   * @param offset the byte offset to start reading from (for resume; 0 for a fresh download)
   * @param confFile true if this is a configuration file, false if it's an index file
   * @param includeChecksum true to request per-packet checksums in the stream
   * @return a FastInputStream ready to read file bytes
   * @throws IOException if the stream cannot be opened or an error occurs
   */
  org.apache.solr.common.util.FastInputStream openFileStream(
      String fileName, long generation, long offset, boolean confFile, boolean includeChecksum)
      throws IOException;

  /** Closes any resources held by this source (e.g., HTTP clients). */
  @Override
  void close() throws IOException;
}
