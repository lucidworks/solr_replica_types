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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.util.Utils;
import org.apache.solr.core.backup.repository.LocalFileSystemRepository;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

public class StorageReplicaPointerTest extends SolrTestCaseJ4 {

  private Path tempDir;
  private LocalFileSystemRepository repository;
  private URI collectionRoot;

  @Before
  public void setUp() throws Exception {
    super.setUp();
    tempDir = createTempDir().toAbsolutePath();
    repository = new LocalFileSystemRepository();
    collectionRoot = tempDir.toUri();
    repository.createDirectory(collectionRoot);
  }

  @After
  public void tearDown() throws Exception {
    if (tempDir != null && Files.exists(tempDir)) {
      repository.deleteDirectory(collectionRoot);
    }
    super.tearDown();
  }

  @Test
  public void testCreatePointerWithCurrentSchemaVersion() {
    StorageReplicaPointer pointer =
        StorageReplicaPointer.create("testCollection", 42, 1234567890000L, "test-publisher");

    assertEquals(1, pointer.getSchemaVersion());
    assertEquals("testCollection", pointer.getCollection());
    assertEquals(42, pointer.getBackupId());
    assertEquals(1234567890000L, pointer.getPublishedAtEpochMs());
    assertEquals("test-publisher", pointer.getPublisherId());
  }

  @Test
  public void testToMapContainsAllFields() {
    StorageReplicaPointer pointer =
        StorageReplicaPointer.create("testCollection", 42, 1234567890000L, "test-publisher");

    Map<String, Object> map = pointer.toMap();

    assertEquals(1, map.get("schemaVersion"));
    assertEquals("testCollection", map.get("collection"));
    assertEquals(42, map.get("backupId"));
    assertEquals(1234567890000L, map.get("publishedAtEpochMs"));
    assertEquals("test-publisher", map.get("publisherId"));
  }

  @Test
  public void testRoundTripThroughMapSerialization() {
    StorageReplicaPointer original =
        StorageReplicaPointer.create("testCollection", 42, 1234567890000L, "test-publisher");

    Map<String, Object> map = original.toMap();
    StorageReplicaPointer deserialized = StorageReplicaPointer.fromMap(map);

    assertEquals(original.getSchemaVersion(), deserialized.getSchemaVersion());
    assertEquals(original.getCollection(), deserialized.getCollection());
    assertEquals(original.getBackupId(), deserialized.getBackupId());
    assertEquals(original.getPublishedAtEpochMs(), deserialized.getPublishedAtEpochMs());
    assertEquals(original.getPublisherId(), deserialized.getPublisherId());
  }

  @Test
  public void testRoundTripThroughJsonSerialization() throws Exception {
    StorageReplicaPointer original =
        StorageReplicaPointer.create("testCollection", 42, 1234567890000L, "test-publisher");

    // Serialize to JSON bytes
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    Utils.writeJson(original.toMap(), baos, false);
    byte[] jsonBytes = baos.toByteArray();

    // Deserialize from JSON bytes
    ByteArrayInputStream bais = new ByteArrayInputStream(jsonBytes);
    StorageReplicaPointer deserialized = StorageReplicaPointer.fromInputStream(bais);

    assertEquals(original.getSchemaVersion(), deserialized.getSchemaVersion());
    assertEquals(original.getCollection(), deserialized.getCollection());
    assertEquals(original.getBackupId(), deserialized.getBackupId());
    assertEquals(original.getPublishedAtEpochMs(), deserialized.getPublishedAtEpochMs());
    assertEquals(original.getPublisherId(), deserialized.getPublisherId());
  }

  @Test
  public void testRoundTripThroughRepositoryStoreAndFrom() throws Exception {
    StorageReplicaPointer original =
        StorageReplicaPointer.create("testCollection", 42, 1234567890000L, "test-publisher");

    // Store to repository
    original.store(repository, collectionRoot);

    // Read back from repository
    StorageReplicaPointer deserialized = StorageReplicaPointer.from(repository, collectionRoot);

    assertNotNull(deserialized);
    assertEquals(original.getSchemaVersion(), deserialized.getSchemaVersion());
    assertEquals(original.getCollection(), deserialized.getCollection());
    assertEquals(original.getBackupId(), deserialized.getBackupId());
    assertEquals(original.getPublishedAtEpochMs(), deserialized.getPublishedAtEpochMs());
    assertEquals(original.getPublisherId(), deserialized.getPublisherId());
  }

  @Test
  public void testFromReturnsNullWhenFileDoesNotExist() throws Exception {
    StorageReplicaPointer pointer = StorageReplicaPointer.from(repository, collectionRoot);
    assertNull(pointer);
  }

  @Test
  public void testStoreOverwritesExistingFile() throws Exception {
    StorageReplicaPointer first =
        StorageReplicaPointer.create("testCollection", 42, 1234567890000L, "first-publisher");
    first.store(repository, collectionRoot);

    StorageReplicaPointer second =
        StorageReplicaPointer.create("testCollection", 99, 9999999999999L, "second-publisher");
    second.store(repository, collectionRoot);

    // Verify second pointer overwrote the first
    StorageReplicaPointer read = StorageReplicaPointer.from(repository, collectionRoot);
    assertNotNull(read);
    assertEquals(99, read.getBackupId());
    assertEquals(9999999999999L, read.getPublishedAtEpochMs());
    assertEquals("second-publisher", read.getPublisherId());
  }

  @Test
  public void testRejectsFutureSchemaVersion() {
    Map<String, Object> futureVersionMap = new HashMap<>();
    futureVersionMap.put("schemaVersion", 999);
    futureVersionMap.put("collection", "testCollection");
    futureVersionMap.put("backupId", 42);
    futureVersionMap.put("publishedAtEpochMs", 1234567890000L);
    futureVersionMap.put("publisherId", "test-publisher");

    SolrException e =
        assertThrows(SolrException.class, () -> StorageReplicaPointer.fromMap(futureVersionMap));
    assertTrue(e.getMessage().contains("Unknown storage-replica pointer schema version"));
    assertTrue(e.getMessage().contains("999"));
    assertEquals(SolrException.ErrorCode.BAD_REQUEST.code, e.code());
  }

  @Test
  public void testRejectsInvalidSchemaVersion() {
    Map<String, Object> invalidVersionMap = new HashMap<>();
    invalidVersionMap.put("schemaVersion", 0);
    invalidVersionMap.put("collection", "testCollection");
    invalidVersionMap.put("backupId", 42);
    invalidVersionMap.put("publishedAtEpochMs", 1234567890000L);
    invalidVersionMap.put("publisherId", "test-publisher");

    SolrException e =
        assertThrows(SolrException.class, () -> StorageReplicaPointer.fromMap(invalidVersionMap));
    assertTrue(e.getMessage().contains("Invalid storage-replica pointer schema version"));
    assertEquals(SolrException.ErrorCode.BAD_REQUEST.code, e.code());
  }

  @Test
  public void testRejectsMissingSchemaVersion() {
    Map<String, Object> missingVersionMap = new HashMap<>();
    // schemaVersion intentionally omitted
    missingVersionMap.put("collection", "testCollection");
    missingVersionMap.put("backupId", 42);
    missingVersionMap.put("publishedAtEpochMs", 1234567890000L);
    missingVersionMap.put("publisherId", "test-publisher");

    SolrException e =
        assertThrows(SolrException.class, () -> StorageReplicaPointer.fromMap(missingVersionMap));
    assertTrue(e.getMessage().contains("missing or invalid required fields"));
    assertEquals(SolrException.ErrorCode.BAD_REQUEST.code, e.code());
  }

  @Test
  public void testRejectsMissingCollection() {
    Map<String, Object> missingCollectionMap = new HashMap<>();
    missingCollectionMap.put("schemaVersion", 1);
    // collection intentionally omitted
    missingCollectionMap.put("backupId", 42);
    missingCollectionMap.put("publishedAtEpochMs", 1234567890000L);
    missingCollectionMap.put("publisherId", "test-publisher");

    SolrException e =
        assertThrows(
            SolrException.class, () -> StorageReplicaPointer.fromMap(missingCollectionMap));
    assertTrue(e.getMessage().contains("missing or invalid required fields"));
    assertEquals(SolrException.ErrorCode.BAD_REQUEST.code, e.code());
  }

  @Test
  public void testRejectsMissingBackupId() {
    Map<String, Object> missingBackupIdMap = new HashMap<>();
    missingBackupIdMap.put("schemaVersion", 1);
    missingBackupIdMap.put("collection", "testCollection");
    // backupId intentionally omitted
    missingBackupIdMap.put("publishedAtEpochMs", 1234567890000L);
    missingBackupIdMap.put("publisherId", "test-publisher");

    SolrException e =
        assertThrows(SolrException.class, () -> StorageReplicaPointer.fromMap(missingBackupIdMap));
    assertTrue(e.getMessage().contains("missing or invalid required fields"));
    assertEquals(SolrException.ErrorCode.BAD_REQUEST.code, e.code());
  }

  @Test
  public void testRejectsMalformedJsonNonObject() {
    String malformedJson = "[1, 2, 3]"; // JSON array instead of object
    ByteArrayInputStream bais =
        new ByteArrayInputStream(malformedJson.getBytes(StandardCharsets.UTF_8));

    SolrException e =
        assertThrows(SolrException.class, () -> StorageReplicaPointer.fromInputStream(bais));
    assertTrue(e.getMessage().contains("expected a JSON object"));
    assertEquals(SolrException.ErrorCode.BAD_REQUEST.code, e.code());
  }

  @Test
  public void testRejectsMalformedJsonInvalidType() {
    Map<String, Object> wrongTypeMap = new HashMap<>();
    wrongTypeMap.put("schemaVersion", "not-a-number"); // Wrong type
    wrongTypeMap.put("collection", "testCollection");
    wrongTypeMap.put("backupId", 42);
    wrongTypeMap.put("publishedAtEpochMs", 1234567890000L);
    wrongTypeMap.put("publisherId", "test-publisher");

    SolrException e =
        assertThrows(SolrException.class, () -> StorageReplicaPointer.fromMap(wrongTypeMap));
    assertTrue(e.getMessage().contains("missing or invalid required fields"));
    assertEquals(SolrException.ErrorCode.BAD_REQUEST.code, e.code());
  }

  @Test
  public void testHandlesLargeBackupId() {
    StorageReplicaPointer pointer =
        StorageReplicaPointer.create(
            "testCollection", Integer.MAX_VALUE, 1234567890000L, "test-publisher");

    Map<String, Object> map = pointer.toMap();
    StorageReplicaPointer deserialized = StorageReplicaPointer.fromMap(map);

    assertEquals(Integer.MAX_VALUE, deserialized.getBackupId());
  }

  @Test
  public void testHandlesLargeTimestamp() {
    StorageReplicaPointer pointer =
        StorageReplicaPointer.create("testCollection", 42, Long.MAX_VALUE, "test-publisher");

    Map<String, Object> map = pointer.toMap();
    StorageReplicaPointer deserialized = StorageReplicaPointer.fromMap(map);

    assertEquals(Long.MAX_VALUE, deserialized.getPublishedAtEpochMs());
  }

  @Test
  public void testHandlesSpecialCharactersInStrings() {
    String specialCollection = "test-collection_123.v2";
    String specialPublisher = "solr-backup/publisher:v1.0";

    StorageReplicaPointer pointer =
        StorageReplicaPointer.create(specialCollection, 42, 1234567890000L, specialPublisher);

    Map<String, Object> map = pointer.toMap();
    StorageReplicaPointer deserialized = StorageReplicaPointer.fromMap(map);

    assertEquals(specialCollection, deserialized.getCollection());
    assertEquals(specialPublisher, deserialized.getPublisherId());
  }

  @Test
  public void testRejectsMissingPublishedAtEpochMs() {
    Map<String, Object> missingTimestampMap = new HashMap<>();
    missingTimestampMap.put("schemaVersion", 1);
    missingTimestampMap.put("collection", "testCollection");
    missingTimestampMap.put("backupId", 42);
    // publishedAtEpochMs intentionally omitted
    missingTimestampMap.put("publisherId", "test-publisher");

    SolrException e =
        assertThrows(SolrException.class, () -> StorageReplicaPointer.fromMap(missingTimestampMap));
    assertTrue(e.getMessage().contains("missing or invalid required fields"));
    assertEquals(SolrException.ErrorCode.BAD_REQUEST.code, e.code());
  }

  @Test
  public void testToleratesAbsentPublisherId() {
    Map<String, Object> noPublisherIdMap = new HashMap<>();
    noPublisherIdMap.put("schemaVersion", 1);
    noPublisherIdMap.put("collection", "testCollection");
    noPublisherIdMap.put("backupId", 42);
    noPublisherIdMap.put("publishedAtEpochMs", 1234567890000L);
    // publisherId intentionally omitted

    StorageReplicaPointer pointer = StorageReplicaPointer.fromMap(noPublisherIdMap);

    assertNotNull(pointer);
    assertEquals("testCollection", pointer.getCollection());
    assertEquals(42, pointer.getBackupId());
    assertEquals(1234567890000L, pointer.getPublishedAtEpochMs());
    assertNull("publisherId should be null when absent", pointer.getPublisherId());

    // Verify toMap() omits the key when null
    Map<String, Object> serialized = pointer.toMap();
    assertFalse("toMap() should omit publisherId when null", serialized.containsKey("publisherId"));
  }
}
