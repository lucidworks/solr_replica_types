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

import java.io.OutputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.core.backup.repository.LocalFileSystemRepository;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Integration tests for {@link StorageContractReader} using {@link LocalFileSystemRepository} as a
 * mock object store.
 *
 * <p>These tests build realistic incremental-backup-style layouts (with {@code index/}, {@code
 * shard_backup_metadata/}, and {@code latest.json}) in a temp directory, then verify the reader
 * resolves them correctly and handles torn-read/eventual-consistency scenarios gracefully.
 */
public class StorageContractReaderTest extends SolrTestCaseJ4 {

  private Path tempDir;
  private LocalFileSystemRepository repository;
  private URI collectionRoot;
  private BackupFilePaths paths;

  private static final String TEST_COLLECTION = "testCollection";
  private static final String TEST_SHARD = "shard1";
  private static final String TEST_PUBLISHER = "test-publisher";

  @Before
  public void setUp() throws Exception {
    super.setUp();
    tempDir = createTempDir().toAbsolutePath();
    repository = new LocalFileSystemRepository();
    collectionRoot = tempDir.toUri();

    // Create the incremental-backup directory structure
    paths = new BackupFilePaths(repository, collectionRoot);
    paths.createIncrementalBackupFolders();
  }

  @After
  public void tearDown() throws Exception {
    if (tempDir != null && Files.exists(tempDir)) {
      repository.deleteDirectory(collectionRoot);
    }
    super.tearDown();
  }

  @Test
  public void testResolveGenerationHappyPath() throws Exception {
    // Arrange: Build a complete generation (backupId 0) with 2 index files
    createIndexFile("file1_abc123", "content of file 1");
    createIndexFile("file2_def456", "content of file 2");

    ShardBackupMetadata metadata = ShardBackupMetadata.empty();
    metadata.addBackedFile("file1_abc123", "segments_1", new Checksum(1001L, 18L));
    metadata.addBackedFile("file2_def456", "_0.cfs", new Checksum(2002L, 18L));

    ShardBackupId shardBackupId = new ShardBackupId(TEST_SHARD, new BackupId(0));
    metadata.store(repository, paths.getShardBackupMetadataDir(), shardBackupId);

    StorageReplicaPointer pointer =
        StorageReplicaPointer.create(
            TEST_COLLECTION, 0, System.currentTimeMillis(), TEST_PUBLISHER);
    pointer.store(repository, collectionRoot);

    // Act
    StorageContractReader.ResolvedGeneration resolved =
        StorageContractReader.resolveGeneration(repository, collectionRoot, TEST_SHARD);

    // Assert
    assertTrue("Expected generation to be ready", resolved.isReady());
    assertEquals(0, resolved.getBackupId());
    assertNotNull(resolved.getMetadata());
    assertEquals(2, resolved.getMetadata().numFiles());
    assertEquals(paths.getIndexDir(), resolved.getIndexDir());

    List<String> uniqueFileNames = resolved.getMetadata().listUniqueFileNames();
    assertTrue(uniqueFileNames.contains("file1_abc123"));
    assertTrue(uniqueFileNames.contains("file2_def456"));
  }

  @Test
  public void testResolveGenerationNoPointer() throws Exception {
    // Arrange: No latest.json exists

    // Act
    StorageContractReader.ResolvedGeneration resolved =
        StorageContractReader.resolveGeneration(repository, collectionRoot, TEST_SHARD);

    // Assert
    assertFalse("Expected not-ready when pointer is absent", resolved.isReady());
  }

  @Test
  public void testResolveGenerationPointerButNoMetadata() throws Exception {
    // Arrange: latest.json points to backupId 0, but the metadata file is missing (torn read)
    StorageReplicaPointer pointer =
        StorageReplicaPointer.create(
            TEST_COLLECTION, 0, System.currentTimeMillis(), TEST_PUBLISHER);
    pointer.store(repository, collectionRoot);

    // Act
    StorageContractReader.ResolvedGeneration resolved =
        StorageContractReader.resolveGeneration(repository, collectionRoot, TEST_SHARD);

    // Assert
    assertFalse(
        "Expected not-ready when metadata is missing (torn read: pointer flipped before metadata visible)",
        resolved.isReady());
  }

  @Test
  public void testResolveGenerationMetadataButMissingIndexFile() throws Exception {
    // Arrange: Metadata references 2 files, but only 1 exists in index/ (torn read)
    createIndexFile("file1_abc123", "content of file 1");
    // file2_def456 intentionally missing

    ShardBackupMetadata metadata = ShardBackupMetadata.empty();
    metadata.addBackedFile("file1_abc123", "segments_1", new Checksum(1001L, 18L));
    metadata.addBackedFile("file2_def456", "_0.cfs", new Checksum(2002L, 12L)); // missing!

    ShardBackupId shardBackupId = new ShardBackupId(TEST_SHARD, new BackupId(0));
    metadata.store(repository, paths.getShardBackupMetadataDir(), shardBackupId);

    StorageReplicaPointer pointer =
        StorageReplicaPointer.create(
            TEST_COLLECTION, 0, System.currentTimeMillis(), TEST_PUBLISHER);
    pointer.store(repository, collectionRoot);

    // Act
    StorageContractReader.ResolvedGeneration resolved =
        StorageContractReader.resolveGeneration(repository, collectionRoot, TEST_SHARD);

    // Assert
    assertFalse(
        "Expected not-ready when index file is missing (torn read: metadata visible before all its index files)",
        resolved.isReady());
  }

  @Test
  public void testResolveGenerationWithEmptyMetadata() throws Exception {
    // Arrange: Metadata exists but has no files (edge case: empty index snapshot)
    ShardBackupMetadata metadata = ShardBackupMetadata.empty();

    ShardBackupId shardBackupId = new ShardBackupId(TEST_SHARD, new BackupId(0));
    metadata.store(repository, paths.getShardBackupMetadataDir(), shardBackupId);

    StorageReplicaPointer pointer =
        StorageReplicaPointer.create(
            TEST_COLLECTION, 0, System.currentTimeMillis(), TEST_PUBLISHER);
    pointer.store(repository, collectionRoot);

    // Act
    StorageContractReader.ResolvedGeneration resolved =
        StorageContractReader.resolveGeneration(repository, collectionRoot, TEST_SHARD);

    // Assert
    assertTrue("Expected generation to be ready even with empty metadata", resolved.isReady());
    assertEquals(0, resolved.getBackupId());
    assertEquals(0, resolved.getMetadata().numFiles());
  }

  @Test
  public void testResolveGenerationMultipleGenerations() throws Exception {
    // Arrange: Create 3 generations (backupId 0, 1, 2); pointer points to 2 (the latest)
    // Generation 0
    createIndexFile("gen0_file1", "gen0 content");
    ShardBackupMetadata metadata0 = ShardBackupMetadata.empty();
    metadata0.addBackedFile("gen0_file1", "segments_1", new Checksum(1001L, 12L));
    metadata0.store(
        repository,
        paths.getShardBackupMetadataDir(),
        new ShardBackupId(TEST_SHARD, new BackupId(0)));

    // Generation 1
    createIndexFile("gen1_file1", "gen1 content");
    ShardBackupMetadata metadata1 = ShardBackupMetadata.empty();
    metadata1.addBackedFile("gen1_file1", "segments_2", new Checksum(2002L, 12L));
    metadata1.store(
        repository,
        paths.getShardBackupMetadataDir(),
        new ShardBackupId(TEST_SHARD, new BackupId(1)));

    // Generation 2 (current)
    createIndexFile("gen2_file1", "gen2 content 1");
    createIndexFile("gen2_file2", "gen2 content 2");
    ShardBackupMetadata metadata2 = ShardBackupMetadata.empty();
    metadata2.addBackedFile("gen2_file1", "segments_3", new Checksum(3003L, 14L));
    metadata2.addBackedFile("gen2_file2", "_1.cfs", new Checksum(3004L, 14L));
    metadata2.store(
        repository,
        paths.getShardBackupMetadataDir(),
        new ShardBackupId(TEST_SHARD, new BackupId(2)));

    // Pointer points to generation 2
    StorageReplicaPointer pointer =
        StorageReplicaPointer.create(
            TEST_COLLECTION, 2, System.currentTimeMillis(), TEST_PUBLISHER);
    pointer.store(repository, collectionRoot);

    // Act
    StorageContractReader.ResolvedGeneration resolved =
        StorageContractReader.resolveGeneration(repository, collectionRoot, TEST_SHARD);

    // Assert
    assertTrue("Expected generation to be ready", resolved.isReady());
    assertEquals(2, resolved.getBackupId());
    assertEquals(2, resolved.getMetadata().numFiles());

    List<String> uniqueFileNames = resolved.getMetadata().listUniqueFileNames();
    assertTrue(uniqueFileNames.contains("gen2_file1"));
    assertTrue(uniqueFileNames.contains("gen2_file2"));
    assertFalse("Should not contain gen0 files", uniqueFileNames.contains("gen0_file1"));
    assertFalse("Should not contain gen1 files", uniqueFileNames.contains("gen1_file1"));
  }

  @Test
  public void testResolveGenerationDifferentShard() throws Exception {
    // Arrange: Create metadata for shard1 AND shard2, pointer to backupId 0
    createIndexFile("file_abc", "shared content");

    // shard1 metadata
    ShardBackupMetadata metadata1 = ShardBackupMetadata.empty();
    metadata1.addBackedFile("file_abc", "segments_1", new Checksum(1001L, 14L));
    metadata1.store(
        repository,
        paths.getShardBackupMetadataDir(),
        new ShardBackupId("shard1", new BackupId(0)));

    // shard2 metadata (different file list)
    createIndexFile("file_xyz", "shard2 content");
    ShardBackupMetadata metadata2 = ShardBackupMetadata.empty();
    metadata2.addBackedFile("file_xyz", "segments_1", new Checksum(2002L, 14L));
    metadata2.store(
        repository,
        paths.getShardBackupMetadataDir(),
        new ShardBackupId("shard2", new BackupId(0)));

    StorageReplicaPointer pointer =
        StorageReplicaPointer.create(
            TEST_COLLECTION, 0, System.currentTimeMillis(), TEST_PUBLISHER);
    pointer.store(repository, collectionRoot);

    // Act: Resolve shard1
    StorageContractReader.ResolvedGeneration resolved1 =
        StorageContractReader.resolveGeneration(repository, collectionRoot, "shard1");

    // Assert
    assertTrue("Expected shard1 to be ready", resolved1.isReady());
    assertEquals(0, resolved1.getBackupId());
    assertEquals(1, resolved1.getMetadata().numFiles());
    assertTrue(resolved1.getMetadata().listUniqueFileNames().contains("file_abc"));

    // Act: Resolve shard2
    StorageContractReader.ResolvedGeneration resolved2 =
        StorageContractReader.resolveGeneration(repository, collectionRoot, "shard2");

    // Assert
    assertTrue("Expected shard2 to be ready", resolved2.isReady());
    assertEquals(0, resolved2.getBackupId());
    assertEquals(1, resolved2.getMetadata().numFiles());
    assertTrue(resolved2.getMetadata().listUniqueFileNames().contains("file_xyz"));
  }

  @Test
  public void testResolvedGenerationNotReadyThrowsOnAccessors() {
    // Arrange
    StorageContractReader.ResolvedGeneration notReady =
        StorageContractReader.ResolvedGeneration.notReady();

    // Assert
    assertFalse(notReady.isReady());
    assertThrows(IllegalStateException.class, notReady::getBackupId);
    assertThrows(IllegalStateException.class, notReady::getMetadata);
    assertThrows(IllegalStateException.class, notReady::getIndexDir);

    // Optional-based accessor should return empty
    assertTrue(notReady.getMetadataOptional().isEmpty());
  }

  @Test
  public void testResolvedGenerationReadyAccessors() throws Exception {
    // Arrange: Build a complete generation
    createIndexFile("file1", "content");
    ShardBackupMetadata metadata = ShardBackupMetadata.empty();
    metadata.addBackedFile("file1", "segments_1", new Checksum(1001L, 7L));

    ShardBackupId shardBackupId = new ShardBackupId(TEST_SHARD, new BackupId(42));
    metadata.store(repository, paths.getShardBackupMetadataDir(), shardBackupId);

    StorageReplicaPointer pointer =
        StorageReplicaPointer.create(
            TEST_COLLECTION, 42, System.currentTimeMillis(), TEST_PUBLISHER);
    pointer.store(repository, collectionRoot);

    // Act
    StorageContractReader.ResolvedGeneration resolved =
        StorageContractReader.resolveGeneration(repository, collectionRoot, TEST_SHARD);

    // Assert all accessors
    assertTrue(resolved.isReady());
    assertEquals(42, resolved.getBackupId());
    assertNotNull(resolved.getMetadata());
    assertEquals(1, resolved.getMetadata().numFiles());
    assertEquals(paths.getIndexDir(), resolved.getIndexDir());
    assertTrue(resolved.getMetadataOptional().isPresent());
    assertEquals(metadata.numFiles(), resolved.getMetadataOptional().get().numFiles());
  }

  @Test
  public void testResolveGenerationLargeFileList() throws Exception {
    // Arrange: Create a generation with many files (stress test the iteration)
    ShardBackupMetadata metadata = ShardBackupMetadata.empty();
    for (int i = 0; i < 50; i++) {
      String uniqueFileName = "file_" + i + "_abcdef";
      createIndexFile(uniqueFileName, "content for file " + i);
      metadata.addBackedFile(
          uniqueFileName,
          "segment_part_" + i,
          new Checksum(
              1000L + i, ("content for file " + i).getBytes(StandardCharsets.UTF_8).length));
    }

    ShardBackupId shardBackupId = new ShardBackupId(TEST_SHARD, new BackupId(0));
    metadata.store(repository, paths.getShardBackupMetadataDir(), shardBackupId);

    StorageReplicaPointer pointer =
        StorageReplicaPointer.create(
            TEST_COLLECTION, 0, System.currentTimeMillis(), TEST_PUBLISHER);
    pointer.store(repository, collectionRoot);

    // Act
    StorageContractReader.ResolvedGeneration resolved =
        StorageContractReader.resolveGeneration(repository, collectionRoot, TEST_SHARD);

    // Assert
    assertTrue("Expected generation with 50 files to be ready", resolved.isReady());
    assertEquals(0, resolved.getBackupId());
    assertEquals(50, resolved.getMetadata().numFiles());
  }

  @Test
  public void testResolveGenerationLargeFileListOneFileMissing() throws Exception {
    // Arrange: Create a generation with many files, but one is missing (torn read)
    ShardBackupMetadata metadata = ShardBackupMetadata.empty();
    for (int i = 0; i < 50; i++) {
      String uniqueFileName = "file_" + i + "_abcdef";
      if (i != 25) { // Skip creating file 25
        createIndexFile(uniqueFileName, "content for file " + i);
      }
      metadata.addBackedFile(
          uniqueFileName,
          "segment_part_" + i,
          new Checksum(
              1000L + i, ("content for file " + i).getBytes(StandardCharsets.UTF_8).length));
    }

    ShardBackupId shardBackupId = new ShardBackupId(TEST_SHARD, new BackupId(0));
    metadata.store(repository, paths.getShardBackupMetadataDir(), shardBackupId);

    StorageReplicaPointer pointer =
        StorageReplicaPointer.create(
            TEST_COLLECTION, 0, System.currentTimeMillis(), TEST_PUBLISHER);
    pointer.store(repository, collectionRoot);

    // Act
    StorageContractReader.ResolvedGeneration resolved =
        StorageContractReader.resolveGeneration(repository, collectionRoot, TEST_SHARD);

    // Assert
    assertFalse(
        "Expected not-ready when one of 50 files is missing (torn read)", resolved.isReady());
  }

  // Helper: Create a dummy index file in the index/ directory
  private void createIndexFile(String fileName, String content) throws Exception {
    URI indexDir = paths.getIndexDir();
    URI fileURI = repository.resolve(indexDir, fileName);
    try (OutputStream os = repository.createOutput(fileURI)) {
      os.write(content.getBytes(StandardCharsets.UTF_8));
    }
  }
}
