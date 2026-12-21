<p align="center">
  <img src="https://openepcis.io/img/openepcis-logo.svg" alt="OpenEPCIS" width="30%">
</p>

[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![Maven Central](https://img.shields.io/maven-central/v/io.openepcis/openepcis-reactive-event-publisher?label=Maven%20Central)](https://central.sonatype.com/artifact/io.openepcis/openepcis-reactive-event-publisher)
[![Stars](https://img.shields.io/github/stars/openepcis/openepcis-reactive-event-publisher?style=social)](https://github.com/openepcis/openepcis-reactive-event-publisher)

<h1 align="center">OpenEPCIS Reactive Event Publisher</h1>

Reactive streaming parser for EPCIS 2.0 JSON/JSON-LD capture and query documents, and for a single bare EPCIS event. Provides `ObjectNodePublisher` for non-blocking parsing of EPCIS events with full Reactive Streams backpressure support and TCK compliance.

## Features

- **Non-blocking JSON parsing** using Jackson's NonBlockingJsonParser
- **Full backpressure support** - stops requesting input when subscriber demand is satisfied
- **Reactive Streams TCK compliant** - verified against the official test compatibility kit
- **Support for early-eventList documents** via automatic retry mechanism
- **Support for a bare EPCIS event** (a single event without the EPCISDocument wrapper)
- **Compatible with Mutiny Multi** and other reactive frameworks (Project Reactor, RxJava)
- **Netty ByteBuf support** for zero-copy integration with Quarkus/Vert.x
- **Minimal dependencies** - no logging framework required (uses JDK Platform Logging)

## Installation

```xml
<dependency>
    <groupId>io.openepcis</groupId>
    <artifactId>openepcis-reactive-event-publisher</artifactId>
    <version>${openepcis.version}</version>
</dependency>
```

## Usage

### From InputStream (most common)

```java
// Default usage
ObjectNodePublisher.fromInputStream(inputStream)
    .toMulti()
    .subscribe()
    .with(node -> process(node));

// With custom buffer size
ObjectNodePublisher.fromInputStream(inputStream, 16_384)
    .toMulti()
    .subscribe()
    .with(node -> process(node));

// With retry support for early-eventList documents
ObjectNodePublisher.fromInputStream(inputStream, () -> new FileInputStream("data.json"))
    .toMulti()
    .subscribe()
    .with(node -> process(node));
```

### From byte array

```java
// Blocking convenience method
byte[] json = Files.readAllBytes(path);
List<ObjectNode> nodes = ObjectNodePublisher.parseAll(json);

// Reactive
ObjectNodePublisher.fromBytes(json)
    .toMulti()
    .filter(EPCISNodes::isEvent)
    .subscribe()
    .with(event -> process(event));
```

### From reactive ByteBuffer source (HTTP streaming)

```java
// From any Flow.Publisher<ByteBuffer>
Flow.Publisher<ByteBuffer> httpBody = ...;

ObjectNodePublisher.from(httpBody)
    .toMulti()
    .subscribe()
    .with(node -> process(node));

// From Mutiny Multi
Multi<ByteBuffer> body = ...;

ObjectNodePublisher.fromMulti(body)
    .toMulti()
    .subscribe()
    .with(node -> process(node));
```

### Using the Builder

```java
// With InputStream
ObjectNodePublisher.builder()
    .inputStream(myInputStream)
    .bufferSize(16_384) // Optional, default is 65_536 (64 KB)
    .retryInputStream(() -> new FileInputStream("data.json"))
    .build();

// With reactive source
ObjectNodePublisher.builder()
    .source(byteBufferPublisher)
    .retrySource(() -> createNewPublisher())
    .build();
```

### Quarkus REST endpoint example

```java
@POST
@Path("/events")
@Consumes(MediaType.APPLICATION_JSON)
public Multi<String> processEvents(Multi<ByteBuffer> body) throws IOException {
    return ObjectNodePublisher.fromMulti(body)
        .toMulti()
        .filter(EPCISNodes::isEvent)
        .map(event -> EPCISNodes.getType(event) + ": " + EPCISNodes.getEventTime(event));
}
```

## Working with parsed nodes

The `EPCISNodes` utility class provides convenient methods:

```java
List<ObjectNode> nodes = ObjectNodePublisher.parseAll(json);

// Extract header and events
ObjectNode header = EPCISNodes.header(nodes).orElseThrow();
List<ObjectNode> events = EPCISNodes.events(nodes);

// Filter by event type
List<ObjectNode> objectEvents = EPCISNodes.filterByType(nodes, "ObjectEvent");

// Check node types
if (EPCISNodes.isHeader(node)) {
    // ...
}

if (EPCISNodes.isEvent(node)) {
    // ...
}

// Get common fields
String eventTime = EPCISNodes.getEventTime(event);
String bizStep = EPCISNodes.getBizStep(event);
String action = EPCISNodes.getAction(event);

// Counts and checks
long eventCount = EPCISNodes.countEvents(nodes);
boolean hasEvents = EPCISNodes.hasEvents(nodes);
boolean hasHeader = EPCISNodes.hasHeader(nodes);
```

## Netty ByteBuf Support

For Netty-based applications (Quarkus, Vert.x):

```java
import io.openepcis.reactive.publisher.ByteBufSupport;

// From Mutiny Multi<ByteBuf>
Multi<ByteBuf> nettyBody = ...;

ByteBufSupport.fromMulti(nettyBody)
    .toMulti()
    .subscribe()
    .with(node -> process(node));

// Quick one-liner (auto-releases ByteBuf)
List<ObjectNode> nodes = ByteBufSupport.parseAll(byteBuf);

// Check if Netty is available
if (ByteBufSupport.isAvailable()) {
    // Netty is on the classpath
}
```

**Note:** Netty dependency is optional. Methods throw `NoClassDefFoundError` if Netty is not on classpath.

## Migration from Pre-0.9.5 (Deprecated Constructors)

If you're using the old constructor-based API, it still works but is deprecated:

```java
// OLD (deprecated) - still works for backward compatibility
new ObjectNodePublisher<>(inputStream);
new ObjectNodePublisher<>(inputStream, retryCallable);
new ObjectNodePublisher<>(reader); // Requires commons-io on classpath
new ObjectNodePublisher<>(reader, retryCallable);

// NEW (recommended) - use factory methods
ObjectNodePublisher.fromInputStream(inputStream);
ObjectNodePublisher.fromInputStream(inputStream, retryCallable);
ObjectNodePublisher.fromPath(path); // Auto-handles retry
ObjectNodePublisher.builder()
    .inputStream(inputStream)
    .build();
```

**Note:** Reader constructors require Apache Commons IO (`commons-io`) on the classpath for `ReaderInputStream` support.

## The Early-EventList Problem

EPCIS JSON documents should have `@context` before `epcisBody.eventList`, but some producers emit them in different order:

```
// PROBLEM: eventList appears before @context
{
  "epcisBody": {
    "eventList": [ ... ]
  },
  "@context": [ ... ],
  "type": "EPCISDocument"
}
```

When this happens, provide a retry callable to handle the second pass:

```java
ObjectNodePublisher.fromInputStream(
    inputStream,
    () -> new FileInputStream("same-file.json") // Retry for second pass
);
```

Without retry callable, the events of such a document are kept in memory until the document ends,
then emitted after the header. With a retry callable they stream one at a time.

## Architecture

```
io.openepcis.reactive.publisher/
├── ObjectNodePublisher.java      # Main reactive publisher (Flow.Publisher<ObjectNode>)
├── AsyncObjectNodeParser.java    # Non-blocking JSON parser using Jackson
├── EPCISNodes.java               # Utilities for working with parsed nodes
├── ByteBufSupport.java           # Netty ByteBuf adapter (optional dependency)
└── ObjectNodeUtil.java           # Internal validation utilities
```

## Thread Safety

Publishers are designed for single-threaded use. Subscribe and consume from one thread only. The publisher handles backpressure correctly - it will pause upstream requests when downstream demand is exhausted.

## Emission Order

1. **Header** - EPCISDocument ObjectNode (must have `type`, `@context`, `schemaVersion`, `creationDate`)
2. **Events** - Each event as separate ObjectNode (with `type` like `ObjectEvent`, `AggregationEvent`, etc.)

For a bare event (input is a single event such as `{"type": "ObjectEvent", ...}` without the document wrapper) there is no header, so exactly one node is emitted: the event itself, including its own `@context`.

## Building

Requires Java 25 and Maven.

```bash
mvn clean verify
```

## Related

- [OpenEPCIS Tools](https://tools.openepcis.io/) - open source EPCIS 2.0 tools and services
- [OpenEPCIS](https://openepcis.io/) - Read more about OpenEPCIS
- [benelog GmbH & Co. KG](https://www.benelog.com/) - Company behind OpenEPCIS
- [GS1 EPCIS Standard](https://www.gs1.org/standards/epcis) - Learn more about EPCIS

## License

Licensed under the [Apache License 2.0](LICENSE).
