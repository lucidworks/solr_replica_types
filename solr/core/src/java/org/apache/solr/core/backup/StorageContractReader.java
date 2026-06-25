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

package org.apache.solr.core.backup;

import java.io.IOException;
import java.net.URI;
import java.util.List;
import java.util.Optional;
import org.apache.solr.core.backup.repository.BackupRepository;

/**
 * Reads and resolves the current generation from the storage-contract format.
 *
 * <p>The storage-contract format is Solr's incremental-backup format, augmented with a mutable
 * {@link StorageReplicaPointer} (latest.json) that points to the current committed state. This
 * reader resolves that pointer to a specific generation's {@link ShardBackupMetadata} and index
 * file list, handling eventual-consistency/torn-read scenarios gracefully.
 *
 * <p>This class is tolerant of transient inconsistencies in storage (e.g., a pointer that
 * references a not-yet-visible metadata file, or metadata that references not-yet-visible index
 * files). Such cases return {@link ResolvedGeneration#notReady()} rather than throwing, allowing
 * the caller to retry on the next poll cycle. Genuinely malformed data (e.g., invalid JSON) will
 * propagate as {@link org.apache.solr.common.SolrException}.
 */
public class StorageContractReader {

  /**
   * Resolves the current generation for a given shard from the storage-contract format.
   *
   * <p>This method:
   *
   * <ol>
   *   <li>Reads the {@link StorageReplicaPointer} (latest.json) to identify the current {@link
   *       BackupId}.
   *   <li>Loads the corresponding {@link ShardBackupMetadata} for the specified shard.
   *   <li>Verifies that all index files referenced by the metadata are present in the {@code
   *       index/} directory.
   *   <li>Returns a {@link ResolvedGeneration} containing the resolved state if all steps succeed,
   *       or {@link ResolvedGeneration#notReady()} if the pointer is absent or any referenced
   *       resources are not yet visible (torn-read scenario).
   * </ol>
   *
   * <p><strong>Eventual Consistency and Torn Reads (Scenario U3):</strong> When the external
   * publisher updates latest.json, there is a window where the metadata file or index files it
   * references may not yet be visible to this reader (due to eventual consistency in object
   * storage). This method treats such scenarios as transient "not ready" states:
   *
   * <ul>
   *   <li>If latest.json is absent → not ready (nothing to hydrate yet).
   *   <li>If the {@link ShardBackupMetadata} file referenced by the pointer is absent → not ready
   *       (torn read; pointer flipped before metadata visible).
   *   <li>If any index file listed in the metadata is missing from {@code index/} → not ready (torn
   *       read; metadata visible before all its index files).
   * </ul>
   *
   * <p>None of these cases throw exceptions; they return {@link ResolvedGeneration#notReady()}. The
   * caller (typically the replica's poller) will retry on the next poll cycle. Malformed data
   * (e.g., invalid JSON in latest.json or metadata) propagates as {@link
   * org.apache.solr.common.SolrException} from the underlying parsers.
   *
   * @param repository the {@link BackupRepository} to read from
   * @param collectionStorageRoot the per-collection storage root URI (contains {@code latest.json},
   *     {@code shard_backup_metadata/}, and {@code index/})
   * @param shardName the shard name to resolve (used to construct the {@link ShardBackupId})
   * @return a {@link ResolvedGeneration} representing the resolved state if ready, or {@link
   *     ResolvedGeneration#notReady()} if the pointer is absent or any referenced resources are not
   *     yet visible
   * @throws IOException if an I/O error occurs while reading from the repository
   */
  public static ResolvedGeneration resolveGeneration(
      BackupRepository repository, URI collectionStorageRoot, String shardName) throws IOException {

    // Step 1: Read the pointer
    StorageReplicaPointer pointer = StorageReplicaPointer.from(repository, collectionStorageRoot);
    if (pointer == null) {
      // Pointer is the source of truth; if it's not there, nothing to hydrate yet
      return ResolvedGeneration.notReady();
    }

    // Step 2: Load the ShardBackupMetadata
    BackupFilePaths paths = new BackupFilePaths(repository, collectionStorageRoot);
    ShardBackupId shardBackupId = new ShardBackupId(shardName, new BackupId(pointer.getBackupId()));
    ShardBackupMetadata metadata =
        ShardBackupMetadata.from(repository, paths.getShardBackupMetadataDir(), shardBackupId);

    if (metadata == null) {
      // Torn read: pointer flipped before metadata visible
      return ResolvedGeneration.notReady();
    }

    // Step 3: Verify all index files are present
    URI indexDir = paths.getIndexDir();
    List<String> uniqueFileNames = metadata.listUniqueFileNames();

    for (String uniqueFileName : uniqueFileNames) {
      URI fileURI = repository.resolve(indexDir, uniqueFileName);
      if (!repository.exists(fileURI)) {
        // Torn read: metadata visible before all its index files
        return ResolvedGeneration.notReady();
      }
    }

    // All resources are present; return the resolved generation
    return ResolvedGeneration.ready(pointer.getBackupId(), metadata, indexDir);
  }

  /**
   * Represents a resolved generation from the storage-contract format.
   *
   * <p>A resolved generation contains the {@link BackupId}, the {@link ShardBackupMetadata} with
   * the full index file list, and the URI for the {@code index/} directory where the files reside.
   * This is sufficient for a hydration source (future work) to copy the files to the local replica.
   *
   * <p>Instances are created via {@link #ready(int, ShardBackupMetadata, URI)} for successfully
   * resolved generations, or {@link #notReady()} for transient "not ready" states (pointer absent,
   * torn read, etc.).
   */
  public static class ResolvedGeneration {
    private final boolean ready;
    private final int backupId;
    private final ShardBackupMetadata metadata;
    private final URI indexDir;

    private ResolvedGeneration(
        boolean ready, int backupId, ShardBackupMetadata metadata, URI indexDir) {
      this.ready = ready;
      this.backupId = backupId;
      this.metadata = metadata;
      this.indexDir = indexDir;
    }

    /**
     * Creates a "ready" resolved generation.
     *
     * @param backupId the resolved {@link BackupId#id}
     * @param metadata the {@link ShardBackupMetadata} with the full index file list
     * @param indexDir the URI for the {@code index/} directory
     * @return a ready {@link ResolvedGeneration}
     */
    public static ResolvedGeneration ready(
        int backupId, ShardBackupMetadata metadata, URI indexDir) {
      return new ResolvedGeneration(true, backupId, metadata, indexDir);
    }

    /**
     * Creates a "not ready" resolved generation.
     *
     * <p>Used when the pointer is absent or any referenced resources are not yet visible (torn
     * read). The caller should retry on the next poll cycle.
     *
     * @return a not-ready {@link ResolvedGeneration}
     */
    public static ResolvedGeneration notReady() {
      return new ResolvedGeneration(false, -1, null, null);
    }

    /**
     * Returns {@code true} if this generation is ready (all resources resolved and present), {@code
     * false} otherwise.
     */
    public boolean isReady() {
      return ready;
    }

    /**
     * Returns the resolved {@link BackupId#id}.
     *
     * @throws IllegalStateException if {@link #isReady()} is {@code false}
     */
    public int getBackupId() {
      if (!ready) {
        throw new IllegalStateException("Cannot get backupId from a not-ready ResolvedGeneration");
      }
      return backupId;
    }

    /**
     * Returns the {@link ShardBackupMetadata} with the full index file list.
     *
     * @throws IllegalStateException if {@link #isReady()} is {@code false}
     */
    public ShardBackupMetadata getMetadata() {
      if (!ready) {
        throw new IllegalStateException("Cannot get metadata from a not-ready ResolvedGeneration");
      }
      return metadata;
    }

    /**
     * Returns the URI for the {@code index/} directory where the index files reside.
     *
     * @throws IllegalStateException if {@link #isReady()} is {@code false}
     */
    public URI getIndexDir() {
      if (!ready) {
        throw new IllegalStateException("Cannot get indexDir from a not-ready ResolvedGeneration");
      }
      return indexDir;
    }

    /**
     * Returns an {@link Optional} containing the {@link ShardBackupMetadata} if ready, or empty
     * otherwise.
     *
     * <p>Convenience method for callers that prefer Optional-based APIs.
     */
    public Optional<ShardBackupMetadata> getMetadataOptional() {
      return ready ? Optional.of(metadata) : Optional.empty();
    }
  }
}
