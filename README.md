# @platformatic/kafka-opentelemetry

OpenTelemetry instrumentation for [@platformatic/kafka](https://github.com/platformatic/kafka).

## Features

- **Tracing**: Comprehensive tracing for Kafka producers and wrapped consumer processors.
- **Semantic Conventions**: Follows OpenTelemetry semantic conventions for messaging systems.
- **Zero Configuration**: Works out of the box with minimal setup.
- **Performance Optimized**: Low-overhead instrumentation designed for production use.
- **Type Safety**: Full TypeScript support with strong typing.

## Installation

```bash
npm install @platformatic/kafka-opentelemetry
```

## Getting Started

### Basic Usage

```typescript
import { NodeTracerProvider } from '@opentelemetry/sdk-trace-node'
import { registerInstrumentations } from '@opentelemetry/instrumentation'
import { KafkaInstrumentation, processWithTracing } from '@platformatic/kafka-opentelemetry'
import { forEach } from 'hwp'

// Initialize OpenTelemetry
const provider = new NodeTracerProvider()
provider.register()

// Register the Kafka instrumentation
registerInstrumentations({
  instrumentations: [new KafkaInstrumentation()]
})

import { Producer, Consumer } from '@platformatic/kafka'

const producer = new Producer({
  clientId: 'my-producer',
  bootstrapBrokers: ['localhost:9092']
})

const consumer = new Consumer({
  groupId: 'my-consumer-group',
  clientId: 'my-consumer',
  bootstrapBrokers: ['localhost:9092']
})

const stream = await consumer.consume({ topics: ['my-topic'] })

// 1. Sync message processing
for await (const message of stream) {
  processWithTracing(message, message => {
    // Process the message here. Spans created in this function are children of the process span.
    // If this function returns a promise and you don't await processWithTracing, then you'll process message in parallel.
  })
}

// 2. Async message processing
for await (const message of stream) {
  await processWithTracing(message, async message => {
    // Process the message here. Spans created in this function are children of the process span.
  })
}

// 3. Callback based message processing
stream.on('data', message => {
  processWithTracing(
    message,
    message => {
      // Process the message here. Spans created in this function are children of the process span.
    },
    () => {
      // Be notified when processing ends.
    }
  )
})

// 4. Concurrent message processing
await forEach(
  stream,
  async message => {
    return processWithTracing(message, async message => {
      // Process the message here. Spans created in this function are children of the process span.
    })
  },
  16
) // 16 is the concurrency level
```

### Configuration Options

| Property                     | Type       | Default     | Description                                                                                                                                                 |
| ---------------------------- | ---------- | ----------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `enabled`                    | `boolean`  | `true`      | If the instrumentation is enabled.                                                                                                                          |
| `producedKeySerializer`      | `Function` | `undefined` | A function to serialized produced keys before tracing them. This function must be synchronous.                                                              |
| `consumedKeySerializer`      | `Function` | `undefined` | A function to serialized consumed keys before tracing them. This function must be synchronous.                                                              |
| beforeProduce                | `Function` | `undefined` | A function to customize a message before sending it to Kafka.This function must be synchronous.                                                             |
| beforeProcess                | `Function` | `undefined` | A function to analyze a consumed message before pushing to the messages stream. This function must be synchronous.                                          |
| `consumedContextPropagation` | `string`   | `'parent'`  | How the process span uses the trace context found in the consumed message headers. Must be `'parent'` or `'link'`. See [Consumer Traces](#consumer-traces). |

### Producer Trace

- **Span Kind**: `PRODUCER`
- **Attributes**:
  - `messaging.system`: `kafka`
  - `messaging.operation.name`: `send`
  - `messaging.operation.type`: `send`
  - `messaging.destination.name`: Topic name
  - `messaging.destination.partition.id`: Partition number (if specified)
  - `messaging.kafka.message.key`: Message key (if present)
  - `messaging.kafka.message.tombstone`: `true` (if no value is present)
  - `error.type`: Error code (if present)

### Consumer Traces

- **Span Kind**: `CONSUMER`
- **Attributes**:
  - `messaging.system`: `kafka`
  - `messaging.operation.name`: `process`
  - `messaging.operation.type`: `process`
  - `messaging.destination.name`: Topic name
  - `messaging.destination.partition.id`: Partition number (if specified)
  - `messaging.kafka.message.key`: Message key (if present)
  - `messaging.kafka.message.tombstone`: `true` (if no value is present)
  - `error.type`: Error code (if present)
- **Parent and links**: set by the `consumedContextPropagation` option.
  - `'parent'` (default): the process span is a child of the producer span found in the message headers. It joins the producer's trace and inherits its sampling decision.
  - `'link'`: the process span starts in the currently active context (as a child of the active span, if any) and gets a span link to the producer span when the message headers carry a valid trace context. Span links are the default way the [OpenTelemetry messaging semantic conventions](https://opentelemetry.io/docs/specs/semconv/messaging/messaging-spans/#consumer-spans) correlate producers and consumers.
  - In both cases, spans created inside the function passed to `processWithTracing` are children of the process span, and the baggage found in the message headers is active there.

## Metrics

This instrumentation automatically exports OpenTelemetry metrics to provide observability into Kafka operations.

#### `messaging.client.sent.messages`

- **Type**: Counter
- **Description**: Number of messages sent by Kafka producers
- **Attributes**:
  - `messaging.system`: `kafka`
  - `messaging.operation.name`: `send`
  - `messaging.destination.name`: Topic name
  - `messaging.destination.partition.id`: Partition ID (when specified)
  - `error.type`: Error code (only present when sending fails)

#### `messaging.client.consumed.messages`

- **Type**: Counter
- **Description**: Number of messages consumed by Kafka consumers
- **Attributes**:
  - `messaging.system`: `kafka`
  - `messaging.operation.name`: `process`
  - `messaging.destination.name`: Topic name
  - `messaging.destination.partition.id`: Partition ID
  - `error.type`: Error code (only present when processing fails)

### Duration Histograms

#### `messaging.client.operation.duration`

- **Type**: Histogram
- **Description**: Duration of Kafka client API operations (ApiVersions, Metadata, Produce, etc.)
- **Unit**: Seconds
- **Bucket Boundaries**: `[0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10]`
- **Attributes**:
  - `messaging.system`: `kafka`
  - `messaging.operation.name`: API operation name (e.g., `ApiVersions`, `Metadata`, `Produce`)
  - `server.address`: Kafka broker host
  - `server.port`: Kafka broker port

#### `messaging.process.duration`

- **Type**: Histogram
- **Description**: Duration of message processing operations in consumers
- **Unit**: Seconds
- **Bucket Boundaries**: `[0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10]`
- **Attributes**:
  - `messaging.system`: `kafka`
  - `messaging.operation.name`: `process`
  - `error.type`: Error code (only present when processing fails)

## Requirements

- Node.js >= 22.14.0

## License

Apache-2.0 - See [LICENSE](LICENSE) for more information.
