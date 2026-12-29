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

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.openepcis.constants.EPCIS;
import io.smallrye.mutiny.Multi;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Tests for documents with a header field after eventList, read from a source that cannot be read twice.
 */
class ObjectNodePublisherContextAtEndTest {

  private static final String RESOURCES = "/object-node-publisher/";

  // Small buffer sizes put chunk boundaries everywhere in the document
  static Stream<Arguments> documents() {
    return Stream.of("OneEvent-earlyEventList-contextAtEnd.json",
            "TwoEvents-earlyEventList-contextAtEnd.json",
            "ThreeEvents-earlyEventList-contextAtEnd.json",
            "TwoEvents-earlyEventList.json")
        .flatMap(file -> Stream.of(65536, 64, 7, 1).map(size -> Arguments.of(file, size)));
  }

  private byte[] bytes(String file) throws IOException {
    try (InputStream in = getClass().getResourceAsStream(RESOURCES + file)) {
      return in.readAllBytes();
    }
  }

  private List<ObjectNode> collect(ObjectNodePublisher<ObjectNode> publisher) {
    return Multi.createFrom().publisher(publisher).subscribe().asStream().toList();
  }

  @ParameterizedTest(name = "{0}, buffer size {1}")
  @MethodSource("documents")
  void withoutRetryGivesTheSameNodesAsWithRetry(String file, int bufferSize) throws IOException {
    byte[] json = bytes(file);

    List<ObjectNode> withoutRetry =
        collect(ObjectNodePublisher.fromInputStream(new ByteArrayInputStream(json), bufferSize));
    // The retry path is the reference: it reads the document twice
    List<ObjectNode> withRetry = collect(ObjectNodePublisher.fromInputStream(
        new ByteArrayInputStream(json), () -> new ByteArrayInputStream(json), bufferSize));

    assertTrue(withoutRetry.size() > 1, "events must not be dropped");
    assertEquals(EPCIS.EPCIS_DOCUMENT, withoutRetry.getFirst().path(EPCIS.TYPE).asText());
    assertTrue(withoutRetry.getFirst().has(EPCIS.CONTEXT), "header carries @context");
    assertEquals(withRetry.toString(), withoutRetry.toString());
  }

  @ParameterizedTest(name = "{0} at the end")
  @ValueSource(strings = {"@context", "type", "schemaVersion", "creationDate"})
  void headerFieldAfterEventListKeepsTheHeaderFirst(String lastField) throws IOException {
    Map<String, String> fields = new LinkedHashMap<>();
    fields.put("@context", "[{\"ex\": \"https://example.com/\"}]");
    fields.put("type", "\"EPCISDocument\"");
    fields.put("schemaVersion", "\"2.0\"");
    fields.put("creationDate", "\"2025-01-01T10:00:00Z\"");
    fields.put("epcisBody", "{\"eventList\": [{\"type\": \"ObjectEvent\", \"ex:a\": \"1\"}, {\"type\": \"ObjectEvent\"}]}");
    fields.put(lastField, fields.remove(lastField));
    byte[] json = fields.entrySet().stream()
        .map(field -> "\"" + field.getKey() + "\": " + field.getValue())
        .collect(Collectors.joining(", ", "{", "}"))
        .getBytes(StandardCharsets.UTF_8);

    List<ObjectNode> nodes =
        collect(ObjectNodePublisher.fromInputStream(new ByteArrayInputStream(json)));
    List<ObjectNode> withRetry = collect(ObjectNodePublisher.fromInputStream(
        new ByteArrayInputStream(json), () -> new ByteArrayInputStream(json)));

    assertEquals(3, nodes.size());
    assertEquals(EPCIS.EPCIS_DOCUMENT, nodes.getFirst().path(EPCIS.TYPE).asText());
    assertEquals("1", nodes.get(1).path("ex:a").asText());
    assertEquals(withRetry.toString(), nodes.toString());
  }
}
