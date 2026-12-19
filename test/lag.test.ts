import { MeterProvider, MetricReader } from '@opentelemetry/sdk-metrics'
import {
  ATTR_MESSAGING_CONSUMER_GROUP_NAME,
  ATTR_MESSAGING_DESTINATION_NAME,
  ATTR_MESSAGING_DESTINATION_PARTITION_ID,
  ATTR_MESSAGING_SYSTEM,
  MESSAGING_SYSTEM_VALUE_KAFKA
} from '@opentelemetry/semantic-conventions/incubating'
import { type Consumer, consumerLagChannel, MessagesStreamModes, stringSerializers } from '@platformatic/kafka'
import { deepStrictEqual } from 'node:assert'
import { test, type TestContext } from 'node:test'
import { metricConsumerLagName } from '../src/attributes.ts'
import { KafkaInstrumentation } from '../src/instrumentation.ts'
import { name, version } from '../src/version.ts'
import { createConsumer, createProducer, createTopic } from './helpers.ts'

class TestMetricReader extends MetricReader {
  protected async onForceFlush (): Promise<void> {}
  protected async onShutdown (): Promise<void> {}
}

function setupMetrics (t: TestContext) {
  const reader = new TestMetricReader()
  const meterProvider = new MeterProvider({ readers: [reader] })
  const instrumentation = new KafkaInstrumentation()
  instrumentation.setMeterProvider(meterProvider)

  t.after(async () => {
    instrumentation.disable()
    await meterProvider.shutdown()
  })

  return { instrumentation, reader }
}

// Data points are keyed by topic and partition since their order follows the order of the broker responses
async function collectLag (reader: MetricReader) {
  const { resourceMetrics } = await reader.collect()
  const kafkaMetrics = resourceMetrics.scopeMetrics.find(
    scope => scope.scope.name === name && scope.scope.version === version
  )
  const lag = kafkaMetrics?.metrics.find(metric => metric.descriptor.name === metricConsumerLagName)

  return new Map(
    (lag?.dataPoints ?? []).map(({ attributes, value }) => {
      const key = `${attributes[ATTR_MESSAGING_DESTINATION_NAME]}:${attributes[ATTR_MESSAGING_DESTINATION_PARTITION_ID]}`
      return [key, { attributes, value }]
    })
  )
}

function lagDataPoint (consumer: Consumer, topic: string, partition: number, value: number) {
  const attributes = {
    [ATTR_MESSAGING_SYSTEM]: MESSAGING_SYSTEM_VALUE_KAFKA,
    [ATTR_MESSAGING_DESTINATION_NAME]: topic,
    [ATTR_MESSAGING_DESTINATION_PARTITION_ID]: partition.toString(),
    [ATTR_MESSAGING_CONSUMER_GROUP_NAME]: consumer.groupId
  }

  return [`${topic}:${partition}`, { attributes, value }] as const
}

async function produce (t: TestContext, topic: string, counts: number[]) {
  const producer = createProducer(t, { serializers: stringSerializers })

  const messages = counts.flatMap((count, partition) => {
    return Array.from({ length: count }, (_, i) => ({ topic, partition, value: `message-${i}` }))
  })

  await producer.send({ messages })
}

// Consumes the topics from the beginning and commits the first messages of the listed partitions.
// The other messages are received but never committed.
async function consumeAndCommit (consumer: Consumer, topics: string[], toCommit: Record<string, number>) {
  const stream = await consumer.consume({
    topics,
    mode: MessagesStreamModes.EARLIEST,
    autocommit: false,
    maxWaitTime: 100
  })

  const remaining = new Map(Object.entries(toCommit))
  let pending = Object.values(toCommit).reduce((total, count) => total + count, 0)

  await new Promise<void>((resolve, reject) => {
    stream.on('data', message => {
      const key = `${message.topic}:${message.partition}`
      const left = remaining.get(key) ?? 0

      if (left === 0) {
        return
      }

      remaining.set(key, left - 1)

      message.commit(error => {
        if (error) {
          reject(error)
          return
        }

        if (--pending === 0) {
          resolve()
        }
      })
    })
  })
}

test('should record the consumer lag of each topic and partition', async t => {
  const { reader } = setupMetrics(t)
  const consumer = createConsumer(t)
  const first = await createTopic(t, true, 2)
  const second = await createTopic(t, true, 1)

  await produce(t, first, [5, 2])
  await produce(t, second, [6])
  await consumeAndCommit(consumer, [first, second], { [`${first}:0`]: 2, [`${second}:0`]: 1 })

  const lag = await consumer.getLag({ topics: [first, second] })
  deepStrictEqual(lag.get(first), [3n, 2n])
  deepStrictEqual(lag.get(second), [5n])

  deepStrictEqual(
    await collectLag(reader),
    new Map([
      lagDataPoint(consumer, first, 0, 3),
      lagDataPoint(consumer, first, 1, 2),
      lagDataPoint(consumer, second, 0, 5)
    ])
  )
})

test('should skip unknown consumer lag values', async t => {
  const { reader } = setupMetrics(t)
  const consumer = createConsumer(t)
  const consumed = await createTopic(t, true, 2)
  const notConsumed = await createTopic(t, true, 1)

  await produce(t, consumed, [4, 4])
  await produce(t, notConsumed, [4])
  await consumeAndCommit(consumer, [consumed], { [`${consumed}:0`]: 1 })

  // Partition 1 is excluded by the filter (-2) and the other topic is not assigned to this consumer (-1)
  const lag = await consumer.getLag({ topics: [consumed, notConsumed], partitions: { [consumed]: [0] } })
  deepStrictEqual(lag.get(consumed), [3n, -2n])
  deepStrictEqual(lag.get(notConsumed), [-1n])

  deepStrictEqual(await collectLag(reader), new Map([lagDataPoint(consumer, consumed, 0, 3)]))
})

test('should not record the consumer lag when the instrumentation is disabled', async t => {
  const { instrumentation, reader } = setupMetrics(t)
  const consumer = createConsumer(t)
  const topic = await createTopic(t, true, 1)

  await produce(t, topic, [3])
  await consumeAndCommit(consumer, [topic], { [`${topic}:0`]: 1 })

  instrumentation.disable()
  deepStrictEqual(consumerLagChannel.hasSubscribers, false)

  await consumer.getLag({ topics: [topic] })
  deepStrictEqual(await collectLag(reader), new Map())

  instrumentation.enable()
  deepStrictEqual(consumerLagChannel.hasSubscribers, true)

  await consumer.getLag({ topics: [topic] })
  deepStrictEqual(await collectLag(reader), new Map([lagDataPoint(consumer, topic, 0, 2)]))
})
