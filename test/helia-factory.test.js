import assert from 'node:assert/strict'
import { afterEach, test } from 'node:test'
import { gossipsub } from '@libp2p/gossipsub'
import { identify } from '@libp2p/identify'
import { noise } from '@libp2p/noise'
import { webSockets } from '@libp2p/websockets'
import { yamux } from '@libp2p/yamux'
import { createHeliaNode } from '../src/helia-factory.js'

const nodes = []
const TOPIC = 'factory-gossipsub-test'
const textEncoder = new TextEncoder()
const textDecoder = new TextDecoder()

afterEach(async () => {
  await Promise.all(nodes.splice(0).map((node) => node.stop()))
})

async function createTestNode() {
  const node = await createHeliaNode({
    libp2p: {
      addresses: { listen: ['/ip4/127.0.0.1/tcp/0/ws'] },
      transports: [webSockets()],
      connectionEncrypters: [noise()],
      streamMuxers: [yamux()],
      services: {
        identify: identify(),
        pubsub: gossipsub({ allowPublishToZeroTopicPeers: true }),
      },
    },
  })

  nodes.push(node)
  await node.start()
  return node
}

function waitFor(check, description, timeout = 10000) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      clearInterval(interval)
      reject(new Error(`Timed out waiting for ${description}`))
    }, timeout)
    const interval = setInterval(() => {
      if (!check()) {
        return
      }
      clearTimeout(timer)
      clearInterval(interval)
      resolve()
    }, 25)
  })
}

test('factory-created Helia nodes exchange GossipSub messages', async () => {
  const publisher = await createTestNode()
  const subscriber = await createTestNode()
  const publisherPubsub = publisher.libp2p.services.pubsub
  const subscriberPubsub = subscriber.libp2p.services.pubsub
  const received = new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('Timed out waiting for GossipSub message')), 10000)
    subscriberPubsub.addEventListener('message', (event) => {
      if (event.detail.topic !== TOPIC) {
        return
      }

      clearTimeout(timer)
      resolve({
        sender: event.detail.from.toString(),
        text: textDecoder.decode(event.detail.data),
      })
    })
  })

  publisherPubsub.subscribe(TOPIC)
  subscriberPubsub.subscribe(TOPIC)
  const subscriberAddress = subscriber.libp2p.getMultiaddrs()[0]
  await publisher.libp2p.dial(subscriberAddress)

  await waitFor(
    () =>
      publisherPubsub
        .getSubscribers(TOPIC)
        .some((peerId) => peerId.toString() === subscriber.libp2p.peerId.toString()),
    'the remote GossipSub subscription',
  )

  const expectedText = 'message sent through GossipSub'
  await publisherPubsub.publish(TOPIC, textEncoder.encode(expectedText))
  const message = await received

  assert.equal(message.sender, publisher.libp2p.peerId.toString())
  assert.equal(message.text, expectedText)
})
