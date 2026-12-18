import { context, SpanKind, SpanStatusCode, trace } from '@opentelemetry/api'
import {
  ATTR_ERROR_TYPE,
  ATTR_MESSAGING_DESTINATION_NAME,
  ATTR_MESSAGING_DESTINATION_PARTITION_ID,
  ATTR_MESSAGING_KAFKA_MESSAGE_KEY,
  ATTR_MESSAGING_KAFKA_MESSAGE_TOMBSTONE,
  ATTR_MESSAGING_OPERATION_NAME,
  ATTR_MESSAGING_OPERATION_TYPE,
  ATTR_MESSAGING_SYSTEM,
  MESSAGING_OPERATION_TYPE_VALUE_PROCESS,
  MESSAGING_SYSTEM_VALUE_KAFKA
} from '@opentelemetry/semantic-conventions/incubating'
import { ShareAcknowledgementModes, stringDeserializers, stringSerializers } from '@platformatic/kafka'
import { deepStrictEqual, ok } from 'node:assert'
import { test } from 'node:test'
import { metricClientOperationDurationName, metricConsumedMessagesName } from '../src/attributes.ts'
import { processWithTracing } from '../src/process.ts'
import { name, version } from '../src/version.ts'
import { createProducer, createShareConsumer, createTopic, runWithTracing } from './helpers.ts'

test('should trace each message of a share consumer', async t => {
  const consumer = await createShareConsumer(t, { deserializers: stringDeserializers })
  const producer = await createProducer(t, { serializers: stringSerializers })
  const topic = await createTopic(t, true)

  const { traceExporter, metricsExporter } = await runWithTracing(t, async () => {
    await producer.send({
      messages: [
        {
          topic,
          key: 'test-key1',
          value: 'test-value',
          headers: {
            'test-header': 'test-header-value'
          },
          partition: 0
        },
        {
          topic,
          key: 'test-key2',
          value: 'test-value',
          partition: 0
        },
        // Tombstone
        {
          topic,
          key: 'test-key3',
          partition: 0
        }
      ]
    })

    let i = 0

    const stream = await consumer.consume({ topics: [topic] })
    for await (const message of stream) {
      processWithTracing(message, () => {})

      if (i++ === 2) {
        break
      }
    }
  })

  const spans = traceExporter.getFinishedSpans()
  const producerSpans = spans.filter(span => span.kind === SpanKind.PRODUCER)
  const consumerSpans = spans.filter(span => span.kind === SpanKind.CONSUMER)

  deepStrictEqual(producerSpans.length, 3)
  deepStrictEqual(consumerSpans.length, 3)

  for (let i = 0; i < 3; i++) {
    deepStrictEqual(consumerSpans[i].name, `process message from ${topic}`)
    deepStrictEqual(consumerSpans[i].spanContext().traceId, producerSpans[i].spanContext().traceId)
    deepStrictEqual(consumerSpans[i].parentSpanContext!.spanId, producerSpans[i].spanContext().spanId)
    deepStrictEqual(consumerSpans[i].status.code, SpanStatusCode.OK)
  }

  const attributes = {
    [ATTR_MESSAGING_SYSTEM]: MESSAGING_SYSTEM_VALUE_KAFKA,
    [ATTR_MESSAGING_OPERATION_NAME]: 'process',
    [ATTR_MESSAGING_DESTINATION_NAME]: topic,
    [ATTR_MESSAGING_DESTINATION_PARTITION_ID]: '0',
    [ATTR_MESSAGING_OPERATION_TYPE]: MESSAGING_OPERATION_TYPE_VALUE_PROCESS
  }

  deepStrictEqual(consumerSpans[0].attributes, { ...attributes, [ATTR_MESSAGING_KAFKA_MESSAGE_KEY]: 'test-key1' })
  deepStrictEqual(consumerSpans[1].attributes, { ...attributes, [ATTR_MESSAGING_KAFKA_MESSAGE_KEY]: 'test-key2' })
  deepStrictEqual(consumerSpans[2].attributes, {
    ...attributes,
    [ATTR_MESSAGING_KAFKA_MESSAGE_KEY]: 'test-key3',
    [ATTR_MESSAGING_KAFKA_MESSAGE_TOMBSTONE]: 'true'
  })

  const metrics = metricsExporter.getMetrics()

  const kafkaMetrics = metrics[0].scopeMetrics.find(
    scope => scope.scope.name === name && scope.scope.version === version
  )
  const consumedMessages = kafkaMetrics?.metrics.find(metric => metric.descriptor.name === metricConsumedMessagesName)

  deepStrictEqual(consumedMessages?.dataPoints.length, 1)
  deepStrictEqual(consumedMessages?.dataPoints[0].value, 3)
  deepStrictEqual(consumedMessages?.dataPoints[0].attributes, {
    [ATTR_MESSAGING_SYSTEM]: MESSAGING_SYSTEM_VALUE_KAFKA,
    [ATTR_MESSAGING_OPERATION_NAME]: 'process',
    [ATTR_MESSAGING_DESTINATION_NAME]: topic,
    [ATTR_MESSAGING_DESTINATION_PARTITION_ID]: '0'
  })

  const apiCalls = kafkaMetrics?.metrics.find(metric => metric.descriptor.name === metricClientOperationDurationName)
  const operations = apiCalls?.dataPoints.map(dataPoint => dataPoint.attributes[ATTR_MESSAGING_OPERATION_NAME])

  ok(operations?.includes('ShareGroupHeartbeat'))
  ok(operations?.includes('ShareFetch'))
})

test('should trace each delivery of a released share message', async t => {
  const consumer = await createShareConsumer(t, { deserializers: stringDeserializers })
  const producer = await createProducer(t, { serializers: stringSerializers })
  const topic = await createTopic(t, true)

  const activeSpanIds: (string | undefined)[] = []

  const { traceExporter } = await runWithTracing(
    t,
    async () => {
      await producer.send({ messages: [{ topic, key: 'test-key', value: 'test-value', partition: 0 }] })

      const stream = await consumer.consume({
        topics: [topic],
        acknowledgementMode: ShareAcknowledgementModes.EXPLICIT
      })

      for await (const message of stream) {
        try {
          await processWithTracing(message, async message => {
            activeSpanIds.push(trace.getSpan(context.active())?.spanContext().spanId)

            if (message.deliveryCount === 1) {
              throw new Error('KABOOM!')
            }
          })

          message.acknowledge('accept')
          break
        } catch {
          message.acknowledge('release')
        }
      }
    },
    {
      beforeProcess (message, span) {
        if ('deliveryCount' in message) {
          span.setAttribute('delivery_count', message.deliveryCount as number)
        }
      }
    }
  )

  const spans = traceExporter.getFinishedSpans()
  const producerSpans = spans.filter(span => span.kind === SpanKind.PRODUCER)
  const consumerSpans = spans.filter(span => span.kind === SpanKind.CONSUMER)

  deepStrictEqual(producerSpans.length, 1)
  deepStrictEqual(consumerSpans.length, 2)
  deepStrictEqual(
    activeSpanIds,
    consumerSpans.map(span => span.spanContext().spanId)
  )

  for (const span of consumerSpans) {
    deepStrictEqual(span.spanContext().traceId, producerSpans[0].spanContext().traceId)
    deepStrictEqual(span.parentSpanContext!.spanId, producerSpans[0].spanContext().spanId)
  }

  deepStrictEqual(consumerSpans[0].status, { code: SpanStatusCode.ERROR, message: 'KABOOM!' })
  deepStrictEqual(consumerSpans[0].attributes[ATTR_ERROR_TYPE], 'PLT_KFK_USER')
  deepStrictEqual(consumerSpans[0].attributes.delivery_count, 1)

  deepStrictEqual(consumerSpans[1].status.code, SpanStatusCode.OK)
  deepStrictEqual(consumerSpans[1].attributes[ATTR_ERROR_TYPE], undefined)
  deepStrictEqual(consumerSpans[1].attributes.delivery_count, 2)
})
