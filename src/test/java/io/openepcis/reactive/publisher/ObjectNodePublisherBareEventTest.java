/*
 * Copyright 2022-2025 benelog GmbH & Co. KG
 *
 *     Licensed under the Apache License, Version 2.0 (the "License");
 *     you may not use this file except in compliance with the License.
 *     You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 *     Unless required by applicable law or agreed to in writing, software
 *     distributed under the License is distributed on an "AS IS" BASIS,
 *     WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *     See the License for the specific language governing permissions and
 *     limitations under the License.
 */
package io.openepcis.reactive.publisher;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.smallrye.mutiny.Multi;
import java.io.IOException;
import java.io.InputStream;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Tests for a single bare EPCIS event as input, and for chunk boundaries inside the root object.
 */
class ObjectNodePublisherBareEventTest {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private static final String RESOURCES = "/object-node-publisher/";

  private List<ObjectNode> publish(String file, int bufferSize) throws IOException {
    InputStream in = getClass().getResourceAsStream(RESOURCES + file);
    ObjectNodePublisher<ObjectNode> publisher = ObjectNodePublisher.fromInputStream(in, bufferSize);
    return Multi.createFrom().publisher(publisher).subscribe().asStream().toList();
  }

  private ObjectNode read(String file) throws IOException {
    try (InputStream in = getClass().getResourceAsStream(RESOURCES + file)) {
      return (ObjectNode) MAPPER.readTree(in);
    }
  }

  @ParameterizedTest(name = "buffer size {0}")
  @ValueSource(ints = {65536, 64, 7, 1})
  void bareEventIsEmittedAsOneNode(int bufferSize) throws IOException {
    List<ObjectNode> nodes = publish("BareEvent.json", bufferSize);

    assertEquals(1, nodes.size());
    // compare as text: the parser reads numbers as long/BigDecimal, readTree as int/double
    assertEquals(read("BareEvent.json").toString(), nodes.getFirst().toString());
  }

  @Test
  void bareEventWithContextAtEndIsEmitted() throws IOException {
    List<ObjectNode> nodes = publish("BareEvent-contextAtEnd.json", 65536);

    assertEquals(1, nodes.size());
    assertEquals("ObjectEvent", nodes.getFirst().get("type").asText());
    assertTrue(nodes.getFirst().has("@context"));
  }

  @Test
  void rootObjectThatIsNeitherDocumentNorEventEmitsNothing() throws IOException {
    assertEquals(0, publish("NotAnEvent.json", 65536).size());
  }

  @ParameterizedTest(name = "buffer size {0}")
  @ValueSource(ints = {7, 1})
  void headerArraySplitAcrossChunksStaysComplete(int bufferSize) throws IOException {
    List<ObjectNode> nodes = publish("OneEvent.json", bufferSize);

    assertEquals(2, nodes.size());
    assertEquals(read("OneEvent.json").get("@context"), nodes.getFirst().get("@context"));
  }
}
