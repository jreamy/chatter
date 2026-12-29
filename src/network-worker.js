import { createHelia } from 'helia'
import { IDBDatastore } from 'datastore-idb'
import { IDBBlockstore } from 'blockstore-idb'
import { CID } from 'multiformats/cid'
import * as raw from 'multiformats/codecs/raw'
import { sha256 } from 'multiformats/hashes/sha2'
import { peerIdFromString } from '@libp2p/peer-id'
import { multiaddr } from '@multiformats/multiaddr'
import { Libp2pOptions } from './libp2p-config.js'

const TOPIC = '_messages._chatter'
const DISCOVERY_TOPIC = '_peer-discovery._p2p._pubsub'
const DISCOVERY_MARKER = '_chatter._peer-discovery._p2p._pubsub'
const PEER_EXCHANGE_TOPIC = '_chatter._peer-exchange._p2p._pubsub'
const TOPIC_SUBSCRIBER_TAG = 'chatter-topic-subscriber'
const TOPIC_SUBSCRIPTION_TIMEOUT = 5000
const DISCOVERY_BLOCK_REQUEST_TIMEOUT = 30000
const DISCOVERY_REFRESH_INTERVAL = 60000
const PEER_EXCHANGE_INTERVAL = 15000
const MAX_EXCHANGED_PEERS = 50
const MAX_ADDRESSES_PER_PEER = 12
const MAX_PEER_EXCHANGE_BYTES = 65536
const textEncoder = new TextEncoder()
const textDecoder = new TextDecoder()

let helia
let pubsub
let disposed = false
let canDial = false
let activeDials = 0
let discoveryInterval
let peerExchangeInterval
let statsInterval
let discoveryRequestRunning = false
let peerExchangeRunning = false
const maxConcurrentDials = 4
const dialQueue = []
const queuedPeers = new Set()
const dialingPeers = new Set()
const subscriptionChecks = new Map()

const emit = (message) => self.postMessage(message)
const errorMessage = (error) =>
  error instanceof Error ? error.message : String(error)

async function pinDiscoveryBlock() {
  const block = textEncoder.encode(DISCOVERY_MARKER)
  const cid = CID.createV1(raw.code, await sha256.digest(block))

  await helia.blockstore.put(cid, block)
  if (!(await helia.pins.isPinned(cid))) {
    for await (const _ of helia.pins.add(cid)) {
      // Consume the pin operation to completion.
    }
  }
  await helia.routing.provide(cid)
  console.log(`pinned: ${cid}`)
}

async function requestDiscoveryBlock() {
  const block = textEncoder.encode(DISCOVERY_MARKER)
  const cid = CID.createV1(raw.code, await sha256.digest(block))
  let receivedBlock = false

  for await (const peer of helia.libp2p.contentRouting.findProviders(cid, {
    signal: AbortSignal.timeout(DISCOVERY_BLOCK_REQUEST_TIMEOUT),
  })) {
    receivedBlock = true
    queuePeerDial(peer.id)
  }

  if (!receivedBlock) {
    throw new Error('The discovery marker block was not returned')
  }
}

async function updateSubscriberTag(peerId, subscribed) {
  try {
    await helia.libp2p.peerStore.merge(peerId, {
      tags: {
        [TOPIC_SUBSCRIBER_TAG]: subscribed ? { value: 100 } : undefined,
      },
    })
  } catch (tagError) {
    console.error(`Unable to update topic tag for ${peerId.toString()}`, tagError)
  }
}

async function waitForTopicSubscription(peerId) {
  const deadline = Date.now() + TOPIC_SUBSCRIPTION_TIMEOUT
  const peerIdString = peerId.toString()

  while (!disposed && Date.now() < deadline) {
    if (
      pubsub
        ?.getSubscribers(TOPIC)
        .some((subscriber) => subscriber.toString() === peerIdString)
    ) {
      return true
    }

    await new Promise((resolve) => setTimeout(resolve, 250))
  }

  return false
}

function verifyTopicSubscription(peerId) {
  const peerIdString = peerId.toString()
  const currentCheck = subscriptionChecks.get(peerIdString)
  if (currentCheck != null) {
    return currentCheck
  }

  const check = (async () => {
    const subscribed = await waitForTopicSubscription(peerId)
    if (disposed) {
      return subscribed
    }

    await updateSubscriberTag(peerId, subscribed)
    if (!subscribed && helia.libp2p.getConnections(peerId).length > 0) {
      await helia.libp2p.hangUp(peerId)
    }
    return subscribed
  })()

  subscriptionChecks.set(peerIdString, check)
  void check.then(
    () => subscriptionChecks.delete(peerIdString),
    () => subscriptionChecks.delete(peerIdString),
  )
  return check
}

function processDialQueue() {
  if (!canDial || disposed || helia == null) {
    return
  }

  while (activeDials < maxConcurrentDials && dialQueue.length > 0) {
    const peerId = dialQueue.shift()
    const peerIdString = peerId.toString()
    queuedPeers.delete(peerIdString)

    if (
      peerIdString === helia.libp2p.peerId.toString() ||
      dialingPeers.has(peerIdString) ||
      helia.libp2p.getConnections(peerId).length > 0
    ) {
      continue
    }

    dialingPeers.add(peerIdString)
    activeDials += 1
    void helia.libp2p
      .dial(peerId)
      .then(() => verifyTopicSubscription(peerId))
      .catch((dialError) => {
        if (!disposed) {
          console.warn(
            `Unable to connect to or verify topic subscription for peer ${peerIdString}`,
            dialError,
          )
        }
      })
      .finally(() => {
        dialingPeers.delete(peerIdString)
        activeDials -= 1
        processDialQueue()
      })
  }
}

function queuePeerDial(peerId) {
  const peerIdString = peerId.toString()

  if (
    disposed ||
    peerIdString === helia.libp2p.peerId.toString() ||
    queuedPeers.has(peerIdString) ||
    dialingPeers.has(peerIdString) ||
    helia.libp2p.getConnections(peerId).length > 0
  ) {
    return
  }

  queuedPeers.add(peerIdString)
  dialQueue.push(peerId)
  processDialQueue()
}

function handlePeerDiscovery(event) {
  queuePeerDial(event.detail.id)
}

async function publishPeerExchange() {
  if (disposed || pubsub == null || peerExchangeRunning) {
    return
  }

  peerExchangeRunning = true
  try {
    const peers = []
    for (const subscriber of pubsub
      .getSubscribers(TOPIC)
      .slice(0, MAX_EXCHANGED_PEERS)) {
      try {
        const info = await helia.libp2p.peerStore.getInfo(subscriber)
        if (info.multiaddrs.length > 0) {
          peers.push({
            id: info.id.toString(),
            multiaddrs: info.multiaddrs
              .slice(0, MAX_ADDRESSES_PER_PEER)
              .map((address) => address.toString()),
          })
        }
      } catch (peerInfoError) {
        console.warn(
          `Unable to share peer information for ${subscriber.toString()}`,
          peerInfoError,
        )
      }
    }

    if (peers.length > 0 && !disposed) {
      try {
        await pubsub.publish(
          PEER_EXCHANGE_TOPIC,
          textEncoder.encode(JSON.stringify({ version: 1, peers })),
        )
      } catch (publishError) {
        console.warn('Unable to publish peer-exchange information', publishError)
      }
    }
  } finally {
    peerExchangeRunning = false
  }
}

function handleSubscriptionChange(event) {
  const { peerId, subscriptions } = event.detail

  for (const subscription of subscriptions) {
    if (subscription.topic !== TOPIC) {
      continue
    }

    if (subscription.subscribe) {
      void updateSubscriberTag(peerId, true)
      void publishPeerExchange()
    } else {
      void updateSubscriberTag(peerId, false)
      void helia.libp2p.hangUp(peerId).catch((hangUpError) => {
        if (!disposed) {
          console.warn(
            `Unable to disconnect non-subscriber ${peerId.toString()}`,
            hangUpError,
          )
        }
      })
    }
  }
}

function handleMessage(event) {
  const { detail: message } = event
  const sender = message.from.toString()

  if (message.topic === PEER_EXCHANGE_TOPIC) {
    if (
      sender === helia.libp2p.peerId.toString() ||
      message.data.byteLength > MAX_PEER_EXCHANGE_BYTES
    ) {
      return
    }

    try {
      const exchange = JSON.parse(textDecoder.decode(message.data))
      if (exchange.version !== 1 || !Array.isArray(exchange.peers)) {
        return
      }

      for (const candidate of exchange.peers.slice(0, MAX_EXCHANGED_PEERS)) {
        if (
          typeof candidate?.id !== 'string' ||
          !Array.isArray(candidate.multiaddrs) ||
          candidate.multiaddrs.length === 0
        ) {
          continue
        }

        try {
          const candidateId = peerIdFromString(candidate.id)
          const addresses = candidate.multiaddrs
            .slice(0, MAX_ADDRESSES_PER_PEER)
            .filter((address) => typeof address === 'string')
            .map((address) => multiaddr(address))

          if (addresses.length === 0) {
            continue
          }

          void helia.libp2p.peerStore
            .merge(candidateId, { multiaddrs: addresses })
            .then(() => queuePeerDial(candidateId))
            .catch((peerStoreError) => {
              if (!disposed) {
                console.warn(
                  `Unable to store exchanged peer ${candidate.id}`,
                  peerStoreError,
                )
              }
            })
        } catch (peerInfoError) {
          console.warn('Ignoring invalid exchanged peer information', peerInfoError)
        }
      }
    } catch (exchangeError) {
      console.warn('Ignoring invalid peer-exchange message', exchangeError)
    }
    return
  }

  if (message.topic !== TOPIC || sender === helia.libp2p.peerId.toString()) {
    return
  }

  const payload = textDecoder.decode(message.data).trim()
  let text = payload
  let isAiGenerated = false
  try {
    const decoded = JSON.parse(payload)
    if (decoded?.type === 'chatter-message' && typeof decoded.text === 'string') {
      text = decoded.text.trim()
      isAiGenerated = decoded.aiGenerated === true
    }
  } catch {
    // Existing peers send plain-text messages.
  }

  if (text) {
    emit({
      type: 'message',
      message: { sender, text, isAiGenerated, timestamp: Date.now() },
    })
  }
}

async function runDiscoveryRequest() {
  if (disposed || discoveryRequestRunning) {
    return
  }

  discoveryRequestRunning = true
  try {
    await requestDiscoveryBlock()
  } catch (blockError) {
    if (!disposed) {
      console.error('Unable to refresh discovery block providers', blockError)
    }
  } finally {
    discoveryRequestRunning = false
  }
}

function updateNetworkStats() {
  emit({
    type: 'stats',
    stats: {
      relayAddresses: helia.libp2p
        .getMultiaddrs()
        .filter((address) => address.toString().includes('/p2p-circuit')).length,
      peers: helia.libp2p.getPeers().length,
      topicPeers: pubsub.getSubscribers(DISCOVERY_TOPIC).length,
    },
  })
}

async function startNode() {
  try {
    const datastore = new IDBDatastore('datastore')
    const blockstore = new IDBBlockstore('./blockstore')
    await datastore.open()
    if (disposed) {
      self.close()
      return
    }
    await blockstore.open()
    if (disposed) {
      self.close()
      return
    }

    helia = await createHelia({
      libp2p: Libp2pOptions,
      datastore,
      blockstore,
      codecs: [raw],
    })
    if (disposed) {
      await helia.stop()
      self.close()
      return
    }
    await helia.start()
    if (disposed) {
      self.close()
      return
    }
    helia.libp2p.addEventListener('peer:discovery', handlePeerDiscovery)
    helia.libp2p.services.dht.setMode('server')

    canDial = true
    processDialQueue()
    pubsub = helia.libp2p.services.pubsub
    pubsub.addEventListener('message', handleMessage)
    pubsub.addEventListener('subscription-change', handleSubscriptionChange)
    pubsub.getSubscribers(TOPIC).forEach((subscriber) => {
      void updateSubscriberTag(subscriber, true)
    })
    pubsub.subscribe(TOPIC)
    pubsub.subscribe(PEER_EXCHANGE_TOPIC)

    void pinDiscoveryBlock().catch((error) =>
      console.error('Unable to pin the discovery marker block', error),
    )
    void runDiscoveryRequest()
    void publishPeerExchange()
    discoveryInterval = setInterval(() => void runDiscoveryRequest(), DISCOVERY_REFRESH_INTERVAL)
    peerExchangeInterval = setInterval(
      () => void publishPeerExchange(),
      PEER_EXCHANGE_INTERVAL,
    )
    updateNetworkStats()
    statsInterval = setInterval(updateNetworkStats, 3000)
    emit({ type: 'ready', peerId: helia.libp2p.peerId.toString() })
    emit({ type: 'status', status: 'Connected' })
  } catch (error) {
    if (!disposed) {
      emit({ type: 'status', status: 'Disconnected' })
      emit({ type: 'error', error: errorMessage(error) })
    }
  }
}

async function publish(requestId, text, aiGenerated) {
  try {
    const data = aiGenerated
      ? JSON.stringify({ type: 'chatter-message', text, aiGenerated: false })
      : text
    await pubsub.publish(TOPIC, textEncoder.encode(data))
    emit({ type: 'publish-result', requestId, timestamp: Date.now() })
  } catch (error) {
    emit({ type: 'publish-result', requestId, error: errorMessage(error) })
  }
}

async function stopNode() {
  if (disposed) {
    return
  }
  disposed = true
  canDial = false
  dialQueue.length = 0
  queuedPeers.clear()
  clearInterval(statsInterval)
  clearInterval(discoveryInterval)
  clearInterval(peerExchangeInterval)

  if (pubsub != null) {
    pubsub.removeEventListener('message', handleMessage)
    pubsub.removeEventListener('subscription-change', handleSubscriptionChange)
    pubsub.unsubscribe(TOPIC)
    pubsub.unsubscribe(PEER_EXCHANGE_TOPIC)
  }
  if (helia != null) {
    helia.libp2p.removeEventListener('peer:discovery', handlePeerDiscovery)
    await helia.stop()
  }
  if (helia != null) {
    self.close()
  }
}

self.addEventListener('message', (event) => {
  const command = event.data
  if (command?.type === 'publish' && pubsub != null && !disposed) {
    void publish(command.requestId, command.text, command.aiGenerated === true)
  } else if (command?.type === 'stop') {
    void stopNode().catch((error) => {
      console.error('Unable to stop the Helia node', error)
      self.close()
    })
  }
})

emit({ type: 'status', status: 'Starting' })
void startNode()
