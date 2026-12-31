
import { peerIdFromString } from '@libp2p/peer-id'
import { multiaddr } from '@multiformats/multiaddr'
import { bootstrapConfig, Libp2pOptions, LocalLibp2pOptions } from './libp2p-config.js'
import {
  TOPIC,
  createHeliaNode,
  PEER_EXCHANGE_TOPIC,
} from './helia-factory.js'

import weald from 'weald' // or `import debug from 'debug'`

// Must be called BEFORE creating the libp2p instance
weald.enable('libp2p:connection-manager*,libp2p:connection-monitor*')

const MAX_EXCHANGED_PEERS = 50
const MAX_ADDRESSES_PER_PEER = 12
const MAX_PEER_EXCHANGE_BYTES = 65536
const BOOTSTRAP_REDIAL_INTERVAL = 60000
const textEncoder = new TextEncoder()
const textDecoder = new TextDecoder()

function setupWorker() {
let helia
let pubsub
let stop
let queuePeerDial
let disposed = false
let statsInterval
let bootstrapRedialInterval
let bootstrapRedialRunning = false

const emit = (message) => self.postMessage(message)
const errorMessage = (error) =>
  error instanceof Error ? error.message : String(error)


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

function updateNetworkStats() {
  console.log({ 
    addrs: helia.libp2p.getMultiaddrs().map(ma => ma.toString()), 
    subs: pubsub.getSubscribers(TOPIC),
    peers: helia.libp2p.getPeers().map(p => p.toString()),
    topics: pubsub.getTopics()
   })
  emit({
    type: 'stats',
    stats: {
      relayAddresses: helia.libp2p
        .getMultiaddrs()
        .filter((address) => address.toString().includes('/p2p-circuit')).length,
      peers: helia.libp2p.getPeers().length,
      topicPeers: pubsub.getSubscribers(TOPIC).length,
    },
  })
}

async function redialBootstrapNodes() {
  if (
    disposed ||
    helia == null ||
    bootstrapRedialRunning ||
    helia.libp2p.getPeers().length >= 5
  ) {
    return
  }

  bootstrapRedialRunning = true
  try {
    const results = await Promise.allSettled(
      bootstrapConfig.list.map((address) =>
        helia.libp2p.dial(multiaddr(address)),
      ),
    )
    results.forEach((result, index) => {
      if (result.status === 'rejected' && !disposed) {
        console.warn(
          `Unable to redial bootstrap node ${bootstrapConfig.list[index]}`,
          result.reason,
        )
      }
    })
  } finally {
    bootstrapRedialRunning = false
  }
}

async function startNode() {
  const isHttp = typeof self !== 'undefined' && self.location?.protocol === 'http:'
  console.log({isHttp, proto: self?.location?.protocol})

  try {
    ({ helia, pubsub, queuePeerDial, stop } = await createHeliaNode(isHttp ? LocalLibp2pOptions : Libp2pOptions))
    if (disposed) {
      await stop()
      self.close()
      return
    }

    pubsub.addEventListener('message', handleMessage)

    if (isHttp) {
      helia.libp2p.addEventListener('peer:discovery', async (evt) => {
        const peerInfo = evt.detail
        console.log("[discovery]", peerInfo.id.toString(), peerInfo.multiaddrs.map(ma => ma.toString()))
        // Dial using the PeerId so libp2p selects the best multiaddr
        await helia.libp2p.dial(peerInfo.id)
      })
    } else {
      helia.libp2p.addEventListener('peer:disconnect', redialBootstrapNodes)
      bootstrapRedialInterval = setInterval(
        redialBootstrapNodes,
        BOOTSTRAP_REDIAL_INTERVAL,
      )
    }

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
  clearInterval(statsInterval)
  clearInterval(bootstrapRedialInterval)

  helia?.libp2p.removeEventListener('peer:disconnect', redialBootstrapNodes)
  if (pubsub != null) {
    pubsub.removeEventListener('message', handleMessage)
  }
  await stop?.()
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
}

setupWorker()
