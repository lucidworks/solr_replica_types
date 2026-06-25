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
package org.apache.solr.common.cloud;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;

import java.util.HashMap;
import java.util.Map;
import org.apache.solr.common.params.CollectionAdminParams;
import org.junit.Test;

/** Unit tests for {@link Replica.Type#STORAGE}. */
public class StorageReplicaTypeTest {

  @Test
  public void testStorageTypeEnumExists() {
    // Verify STORAGE enum constant exists and has expected properties
    Replica.Type storage = Replica.Type.STORAGE;
    assertNotNull(storage);
    assertFalse("STORAGE replicas should not be leader eligible", storage.leaderEligible);
    assertFalse(
        "STORAGE replicas should not require transaction log", storage.requireTransactionLog);
    assertEquals(
        "STORAGE replicas should replicate from leader (for now)",
        true,
        storage.replicateFromLeader);
    assertEquals(
        "STORAGE numReplicasPropertyName should match constant",
        CollectionAdminParams.STORAGE_REPLICAS,
        storage.numReplicasPropertyName);
    assertEquals("storageReplicas", storage.numReplicasPropertyName);
  }

  @Test
  public void testStorageTypeGetByString() {
    // Test Type.get("STORAGE") resolves correctly
    Replica.Type storage = Replica.Type.get("STORAGE");
    assertEquals(Replica.Type.STORAGE, storage);
  }

  @Test
  public void testStorageTypeValueOf() {
    // Test Type.valueOf("STORAGE") works
    Replica.Type storage = Replica.Type.valueOf("STORAGE");
    assertEquals(Replica.Type.STORAGE, storage);
  }

  @Test
  public void testStorageReplicaRoundTrip() {
    // Create a Replica with type=STORAGE and verify it round-trips through map/JSON
    Map<String, Object> props = new HashMap<>();
    props.put(Replica.ReplicaStateProps.CORE_NAME, "core_test");
    props.put(Replica.ReplicaStateProps.NODE_NAME, "node1:8983_solr");
    props.put(Replica.ReplicaStateProps.BASE_URL, "http://node1:8983/solr");
    props.put(Replica.ReplicaStateProps.STATE, Replica.State.ACTIVE.toString());
    props.put(Replica.ReplicaStateProps.TYPE, "STORAGE");

    Replica replica = new Replica("replica1", props, "collection1", "shard1");

    // Verify the replica has STORAGE type
    assertEquals(Replica.Type.STORAGE, replica.getType());

    // Verify it serializes and deserializes correctly
    Map<String, Object> serialized = replica.getProperties();
    assertEquals("STORAGE", serialized.get(Replica.ReplicaStateProps.TYPE));

    // Recreate from the serialized map
    Replica deserialized = new Replica("replica1", serialized, "collection1", "shard1");
    assertEquals(Replica.Type.STORAGE, deserialized.getType());
    assertEquals(replica.getType(), deserialized.getType());
  }

  @Test
  public void testStorageReplicaCloneConstructor() {
    // Test the clone constructor preserves STORAGE type
    Map<String, Object> props = new HashMap<>();
    props.put(Replica.ReplicaStateProps.CORE_NAME, "core_test");
    props.put(Replica.ReplicaStateProps.NODE_NAME, "node1:8983_solr");
    props.put(Replica.ReplicaStateProps.BASE_URL, "http://node1:8983/solr");
    props.put(Replica.ReplicaStateProps.TYPE, "STORAGE");

    Replica original = new Replica("replica1", props, "collection1", "shard1");
    Replica cloned =
        new Replica(
            original.getName(),
            original.getNodeName(),
            original.getCollection(),
            original.getShard(),
            original.getCoreName(),
            original.getState(),
            original.getType(),
            original.getProperties());

    assertEquals(Replica.Type.STORAGE, cloned.getType());
    assertEquals(original.getType(), cloned.getType());
  }
}
