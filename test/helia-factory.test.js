import assert from 'node:assert/strict'
import { after, before, describe, test } from 'node:test'
import { gossipsub } from '@libp2p/gossipsub'
import { identify } from '@libp2p/identify'
import { noise } from '@libp2p/noise'
import { webSockets } from '@libp2p/websockets'
import { yamux } from '@libp2p/yamux'
import {
  createHeliaNode,
  PEER_EXCHANGE_TOPIC,
  TOPIC,
} from '../src/helia-factory.js'

const textEncoder = new TextEncoder()
const textDecoder = new TextDecoder()

function waitFor(check, description, timeout = 10000) {
  return new Promise((resolve, reject) => {
    let interval
    const timer = setTimeout(() => {
      clearInterval(interval)
      reject(new Error(`Timed out waiting for ${description}`))
    }, timeout)
    interval = setInterval(() => {
      if (!check()) {
        return
      }
      clearTimeout(timer)
      clearInterval(interval)
      resolve()
    }, 25)
  })
}

function receiveMessage(pubsub, topic) {
  return new Promise((resolve, reject) => {
    const timeout = setTimeout(() => {
      pubsub.removeEventListener('message', handleMessage)
      reject(new Error(`Timed out waiting for a message on ${topic}`))
    }, 10000)
    const handleMessage = (event) => {
      if (event.detail.topic !== topic) {
        return
      }

      clearTimeout(timeout)
      pubsub.removeEventListener('message', handleMessage)
      resolve({
        sender: event.detail.from.toString(),
        text: textDecoder.decode(event.detail.data),
      })
    }

    pubsub.addEventListener('message', handleMessage)
  })
}

describe('createHeliaNode GossipSub setup', () => {
  let publisher
  let subscriber
  let subscriberStopped = false

  before(async () => {
    const createTestOptions = () => ({
      addresses: { listen: ['/ip4/127.0.0.1/tcp/0/ws'] },
      transports: [webSockets()],
      connectionEncrypters: [noise()],
      streamMuxers: [yamux()],
      services: {
        identify: identify(),
        pubsub: gossipsub({ allowPublishToZeroTopicPeers: true }),
      },
    })
    publisher = await createHeliaNode(createTestOptions())
    subscriber = await createHeliaNode(createTestOptions())
    await publisher.helia.libp2p.dial(
      subscriber.helia.libp2p.getMultiaddrs()[0],
    )

    await waitFor(
      () =>
        publisher.pubsub
          .getSubscribers(TOPIC)
          .some(
            (peerId) =>
              peerId.toString() === subscriber.helia.libp2p.peerId.toString(),
          ) &&
        subscriber.pubsub
          .getSubscribers(TOPIC)
          .some(
            (peerId) =>
              peerId.toString() === publisher.helia.libp2p.peerId.toString(),
          ),
      'both peers to recognize each other as chat subscribers',
    )
  })

  after(async () => {
    await Promise.all([
      publisher?.stop(),
      subscriberStopped ? undefined : subscriber?.stop(),
    ])
  })

  test('subscribes each node to chat and peer-exchange topics', () => {
    for (const node of [publisher, subscriber]) {
      assert.ok(node.pubsub.getTopics().includes(TOPIC))
      assert.ok(node.pubsub.getTopics().includes(PEER_EXCHANGE_TOPIC))
    }
  })

  test('reports each connected peer as subscribed to the chat topic', () => {
    assert.ok(
      publisher.pubsub
        .getSubscribers(TOPIC)
        .some(
          (peerId) =>
            peerId.toString() === subscriber.helia.libp2p.peerId.toString(),
        ),
    )
    assert.ok(
      subscriber.pubsub
        .getSubscribers(TOPIC)
        .some(
          (peerId) =>
            peerId.toString() === publisher.helia.libp2p.peerId.toString(),
        ),
    )
  })

  test('delivers GossipSub messages in both directions', async () => {
    const fromPublisher = receiveMessage(subscriber.pubsub, TOPIC)
    const fromSubscriber = receiveMessage(publisher.pubsub, TOPIC)
    const publisherText = 'message from publisher'
    const subscriberText = 'message from subscriber'

    await Promise.all([
      publisher.pubsub.publish(TOPIC, textEncoder.encode(publisherText)),
      subscriber.pubsub.publish(TOPIC, textEncoder.encode(subscriberText)),
    ])

    const [publisherMessage, subscriberMessage] = await Promise.all([
      fromPublisher,
      fromSubscriber,
    ])

    assert.deepEqual(publisherMessage, {
      sender: publisher.helia.libp2p.peerId.toString(),
      text: publisherText,
    })
    assert.deepEqual(subscriberMessage, {
      sender: subscriber.helia.libp2p.peerId.toString(),
      text: subscriberText,
    })
  })

  test('stop unsubscribes and stops the factory-created node', async () => {
    await subscriber.stop()
    subscriberStopped = true

    assert.equal(subscriber.pubsub.getTopics().includes(TOPIC), false)
    assert.equal(subscriber.pubsub.getTopics().includes(PEER_EXCHANGE_TOPIC), false)
    assert.equal(subscriber.helia.libp2p.status, 'stopped')
  })
})
