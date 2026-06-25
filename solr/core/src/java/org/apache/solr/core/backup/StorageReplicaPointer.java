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
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.util.Utils;
import org.apache.solr.core.backup.repository.BackupRepository;
import org.apache.solr.util.IndexInputInputStream;

/**
 * Represents the storage-replica pointer file (latest.json).
 *
 * <p>This file serves as a mutable pointer to the current committed state of a collection in the
 * storage-contract format (Solr's incremental-backup format). It points to a specific {@link
 * BackupId} whose committed state is considered "current" for storage-pull replicas.
 *
 * <p>The pointer is published by an external process (e.g., solr-incremental-backup) and consumed
 * by storage-pull replicas to determine which backup generation to pull from.
 *
 * <p>This class provides the pointer model only. Resolution to {@link ShardBackupMetadata} and
 * torn-read handling are handled separately.
 */
public class StorageReplicaPointer {

  /** The filename for the storage-replica pointer in the collection storage root. */
  public static final String LATEST_POINTER_FILENAME = "latest.json";

  /** Current schema version for the pointer format. */
  private static final int CURRENT_SCHEMA_VERSION = 1;

  private final int schemaVersion;
  private final String collection;
  private final int backupId;
  private final long publishedAtEpochMs;
  private final String publisherId;

  /**
   * Constructs a StorageReplicaPointer.
   *
   * @param schemaVersion the schema version (must be {@link #CURRENT_SCHEMA_VERSION})
   * @param collection the collection name
   * @param backupId the incremental-backup {@link BackupId#id} that is current
   * @param publishedAtEpochMs the epoch milliseconds when this pointer was published
   * @param publisherId free-form provenance string (e.g., "solr-incremental-backup")
   */
  public StorageReplicaPointer(
      int schemaVersion,
      String collection,
      int backupId,
      long publishedAtEpochMs,
      String publisherId) {
    this.schemaVersion = schemaVersion;
    this.collection = collection;
    this.backupId = backupId;
    this.publishedAtEpochMs = publishedAtEpochMs;
    this.publisherId = publisherId;
  }

  /**
   * Creates a new StorageReplicaPointer with the current schema version.
   *
   * @param collection the collection name
   * @param backupId the incremental-backup {@link BackupId#id} that is current
   * @param publishedAtEpochMs the epoch milliseconds when this pointer was published
   * @param publisherId free-form provenance string (e.g., "solr-incremental-backup")
   */
  public static StorageReplicaPointer create(
      String collection, int backupId, long publishedAtEpochMs, String publisherId) {
    return new StorageReplicaPointer(
        CURRENT_SCHEMA_VERSION, collection, backupId, publishedAtEpochMs, publisherId);
  }

  public int getSchemaVersion() {
    return schemaVersion;
  }

  public String getCollection() {
    return collection;
  }

  public int getBackupId() {
    return backupId;
  }

  public long getPublishedAtEpochMs() {
    return publishedAtEpochMs;
  }

  public String getPublisherId() {
    return publisherId;
  }

  /**
   * Converts this pointer to a Map for JSON serialization.
   *
   * @return a Map representation of this pointer
   */
  public Map<String, Object> toMap() {
    Map<String, Object> map = new HashMap<>();
    map.put("schemaVersion", schemaVersion);
    map.put("collection", collection);
    map.put("backupId", backupId);
    map.put("publishedAtEpochMs", publishedAtEpochMs);
    // publisherId is optional; omit when null so serialized JSON stays schema-valid
    if (publisherId != null) {
      map.put("publisherId", publisherId);
    }
    return map;
  }

  /**
   * Reads a StorageReplicaPointer from a {@link BackupRepository}.
   *
   * @param repository the storage repository to read from
   * @param collectionStorageRoot URI for the collection storage root (e.g.,
   *     $LOCATION/$NAME/$COLLECTION)
   * @return a StorageReplicaPointer object if the file exists, null otherwise
   * @throws IOException if an I/O error occurs
   * @throws SolrException if the schema version is unknown or the file is malformed
   */
  public static StorageReplicaPointer from(BackupRepository repository, URI collectionStorageRoot)
      throws IOException {
    if (!repository.exists(repository.resolve(collectionStorageRoot, LATEST_POINTER_FILENAME))) {
      return null;
    }

    try (IndexInput is =
        repository.openInput(collectionStorageRoot, LATEST_POINTER_FILENAME, IOContext.DEFAULT)) {
      return fromInputStream(new IndexInputInputStream(is));
    }
  }

  /**
   * Parses a StorageReplicaPointer from an InputStream.
   *
   * @param is the input stream to read from
   * @return a StorageReplicaPointer object
   * @throws SolrException if the schema version is unknown or the file is malformed
   */
  public static StorageReplicaPointer fromInputStream(InputStream is) {
    try {
      @SuppressWarnings({"unchecked"})
      Map<String, Object> map = (Map<String, Object>) Utils.fromJSON(is);
      return fromMap(map);
    } catch (ClassCastException e) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          "Malformed storage-replica pointer: expected a JSON object",
          e);
    }
  }

  /**
   * Parses a StorageReplicaPointer from a Map.
   *
   * @param map the Map to parse
   * @return a StorageReplicaPointer object
   * @throws SolrException if the schema version is unknown or required fields are missing
   */
  public static StorageReplicaPointer fromMap(Map<String, Object> map) {
    try {
      int schemaVersion = ((Number) map.get("schemaVersion")).intValue();

      // Reject unknown schema versions cleanly
      if (schemaVersion > CURRENT_SCHEMA_VERSION) {
        throw new SolrException(
            SolrException.ErrorCode.BAD_REQUEST,
            "Unknown storage-replica pointer schema version: "
                + schemaVersion
                + ". Current version: "
                + CURRENT_SCHEMA_VERSION
                + ". Please upgrade Solr to read this pointer.");
      }

      if (schemaVersion < 1) {
        throw new SolrException(
            SolrException.ErrorCode.BAD_REQUEST,
            "Invalid storage-replica pointer schema version: " + schemaVersion);
      }

      String collection = (String) map.get("collection");
      if (collection == null || collection.isEmpty()) {
        throw new SolrException(
            SolrException.ErrorCode.BAD_REQUEST,
            "Malformed storage-replica pointer: missing or invalid required fields (collection)");
      }
      int backupId = ((Number) map.get("backupId")).intValue();
      long publishedAtEpochMs = ((Number) map.get("publishedAtEpochMs")).longValue();
      String publisherId = (String) map.get("publisherId");

      return new StorageReplicaPointer(
          schemaVersion, collection, backupId, publishedAtEpochMs, publisherId);
    } catch (NullPointerException | ClassCastException e) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          "Malformed storage-replica pointer: missing or invalid required fields",
          e);
    }
  }

  /**
   * Stores this pointer to a {@link BackupRepository}.
   *
   * <p>NOTE: This method is provided for test fixtures and the future external publisher. The
   * production publisher (which writes latest.json atomically) is out of scope for this PR.
   *
   * @param repository the storage repository to write to
   * @param collectionStorageRoot URI for the collection storage root (e.g.,
   *     $LOCATION/$NAME/$COLLECTION)
   * @throws IOException if an I/O error occurs
   */
  public void store(BackupRepository repository, URI collectionStorageRoot) throws IOException {
    URI fileURI = repository.resolve(collectionStorageRoot, LATEST_POINTER_FILENAME);

    // Delete existing file if present (matching ShardBackupMetadata.store behavior)
    if (repository.exists(fileURI)) {
      repository.delete(collectionStorageRoot, Set.of(LATEST_POINTER_FILENAME));
    }

    try (OutputStream os = repository.createOutput(fileURI)) {
      Utils.writeJson(toMap(), os, false);
    }
  }
}
