import { useEffect, useRef, useState } from 'react'
import { createHelia } from 'helia'
import { Libp2pOptions } from './libp2p-config.js'
import { IDBDatastore } from 'datastore-idb';
import { IDBBlockstore } from 'blockstore-idb';
import { CID } from 'multiformats/cid'
import * as raw from 'multiformats/codecs/raw'
import { sha256 } from 'multiformats/hashes/sha2'
import { peerIdFromString } from '@libp2p/peer-id'
import { multiaddr } from '@multiformats/multiaddr'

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

async function pinDiscoveryBlock(helia) {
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

async function requestDiscoveryBlock(helia, queuePeerDial) {
  const block = textEncoder.encode(DISCOVERY_MARKER)
  const cid = CID.createV1(raw.code, await sha256.digest(block))
  let requestError

  try {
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
    return
  } catch (error) {
    requestError = error
  }

  console.warn('Unable to fetch the discovery marker block:', requestError)
}

function App() {
  const [messages, setMessages] = useState([])
  const [draft, setDraft] = useState('')
  const [status, setStatus] = useState('Starting')
  const [networkStats, setNetworkStats] = useState({
    relayAddresses: 0,
    peers: 0,
    topicPeers: 0,
  })
  const [error, setError] = useState('')
  const [ready, setReady] = useState(false)
  const [peerId, setPeerId] = useState('')
  const messagesRef = useRef(null)
  const pubsubRef = useRef(null)
  const peerIdRef = useRef('')

  useEffect(() => {
    let helia
    let pubsub
    let statsInterval
    let discoveryInterval
    let peerExchangeInterval
    let disposed = false
    let discoveryRequestRunning = false
    let peerExchangeRunning = false
    let canDial = false
    let activeDials = 0
    const maxConcurrentDials = 4
    const dialQueue = []
    const queuedPeers = new Set()
    const dialingPeers = new Set()
    const subscriptionChecks = new Map()

    const updateSubscriberTag = async (peerId, subscribed) => {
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

    const waitForTopicSubscription = async (peerId) => {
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

    const verifyTopicSubscription = (peerId) => {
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

        if (subscribed) {
          await updateSubscriberTag(peerId, true)
          return true
        }

        await updateSubscriberTag(peerId, false)
        if (helia.libp2p.getConnections(peerId).length > 0) {
          await helia.libp2p.hangUp(peerId)
        }
        return false
      })()

      subscriptionChecks.set(peerIdString, check)
      void check.then(
        () => subscriptionChecks.delete(peerIdString),
        () => subscriptionChecks.delete(peerIdString),
      )
      return check
    }

    const handleSubscriptionChange = (event) => {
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

    const processDialQueue = () => {
      if (!canDial || disposed || helia == null) {
        return
      }

      while (activeDials < maxConcurrentDials && dialQueue.length > 0) {
        const peerId = dialQueue.shift()
        const peerIdString = peerId.toString()
        queuedPeers.delete(peerIdString)

        if (
          peerIdString === peerIdRef.current ||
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

    const queuePeerDial = (peerId) => {
      const peerIdString = peerId.toString()

      if (
        disposed ||
        peerIdString === peerIdRef.current ||
        queuedPeers.has(peerIdString) ||
        dialingPeers.has(peerIdString) ||
        helia?.libp2p.getConnections(peerId).length > 0
      ) {
        return
      }

      queuedPeers.add(peerIdString)
      dialQueue.push(peerId)
      processDialQueue()
    }

    const handlePeerDiscovery = (event) => {
      queuePeerDial(event.detail.id)
    }

    const handleMessage = (event) => {
      const { detail: message } = event
      const sender = message.from.toString()

      if (message.topic === PEER_EXCHANGE_TOPIC) {
        if (
          sender === peerIdRef.current ||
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

      if (message.topic !== TOPIC || sender === peerIdRef.current) {
        return
      }

      const text = textDecoder.decode(message.data).trim()
      if (!text) {
        return
      }

      setMessages((current) => [
        ...current,
        {
          id: `${sender}-${Date.now()}-${Math.random()}`,
          sender,
          text,
          timestamp: Date.now(),
        },
      ])
    }

    const publishPeerExchange = async () => {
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

    const runDiscoveryRequest = async () => {
      if (disposed || discoveryRequestRunning) {
        return
      }

      discoveryRequestRunning = true
      try {
        await requestDiscoveryBlock(helia, queuePeerDial)
      } catch (blockError) {
        if (!disposed) {
          console.error('Unable to refresh discovery block providers', blockError)
        }
      } finally {
        discoveryRequestRunning = false
      }
    }

    const startNode = async () => {
      try {
        const datastore = new IDBDatastore('datastore')
        const blockstore = new IDBBlockstore('./blockstore')

        await datastore.open()
        await blockstore.open()

        helia = await createHelia({
          libp2p: Libp2pOptions,
          datastore,
          blockstore,
          codecs: [raw],
        })

        await helia.start()
        helia.libp2p.addEventListener('peer:discovery', handlePeerDiscovery)

        // allow serving blocks
        helia.libp2p.services.dht.setMode('server')

        if (disposed) {
          helia.libp2p.removeEventListener('peer:discovery', handlePeerDiscovery)
          await helia.stop()
          return
        }

        peerIdRef.current = helia.libp2p.peerId.toString()
        setPeerId(peerIdRef.current)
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
        pubsubRef.current = pubsub
        void pinDiscoveryBlock(helia)
        void runDiscoveryRequest()
        void publishPeerExchange()
        discoveryInterval = setInterval(() => {
          void runDiscoveryRequest()
        }, DISCOVERY_REFRESH_INTERVAL)
        peerExchangeInterval = setInterval(() => {
          void publishPeerExchange()
        }, PEER_EXCHANGE_INTERVAL)

        const updateNetworkStats = () => {
          setNetworkStats({
            relayAddresses: helia.libp2p
              .getMultiaddrs()
              .filter((address) => address.toString().includes('/p2p-circuit'))
              .length,
            peers: helia.libp2p.getPeers().length,
            topicPeers: pubsub.getSubscribers(DISCOVERY_TOPIC).length,
          })
        }

        updateNetworkStats()
        statsInterval = setInterval(updateNetworkStats, 3000)
        setStatus('Connected')
        setReady(true)
      } catch (startError) {
        if (!disposed) {
          setStatus('Disconnected')
          setError(
            startError instanceof Error ? startError.message : String(startError),
          )
        }
      }
    }

    void startNode()

    return () => {
      disposed = true
      dialQueue.length = 0
      queuedPeers.clear()
      clearInterval(statsInterval)
      clearInterval(discoveryInterval)
      clearInterval(peerExchangeInterval)
      pubsub?.removeEventListener('message', handleMessage)
      pubsub?.removeEventListener(
        'subscription-change',
        handleSubscriptionChange,
      )
      pubsub?.unsubscribe(TOPIC)
      pubsub?.unsubscribe(PEER_EXCHANGE_TOPIC)
      pubsubRef.current = null

      if (helia != null) {
        helia.libp2p.removeEventListener('peer:discovery', handlePeerDiscovery)
        void helia.stop().catch((stopError) => {
          console.error('Unable to stop the Helia node', stopError)
        })
      }
    }
  }, [])

  useEffect(() => {
    const messagesElement = messagesRef.current
    if (messagesElement != null) {
      messagesElement.scrollTop = messagesElement.scrollHeight
    }
  }, [messages])

  const sendMessage = async (event) => {
    event.preventDefault()
    const text = draft.trim()
    const pubsub = pubsubRef.current

    if (!text || pubsub == null) {
      return
    }

    try {
      await pubsub.publish(TOPIC, textEncoder.encode(text))
      const timestamp = Date.now()
      setMessages((current) => [
        ...current,
        {
          id: `${peerIdRef.current}-${timestamp}-${Math.random()}`,
          sender: peerIdRef.current,
          text,
          timestamp,
        },
      ])
      setDraft('')
      setError('')
    } catch (publishError) {
      setError(
        publishError instanceof Error ? publishError.message : String(publishError),
      )
    }
  }

  return (
    <main className="chat">
      <header className="chat-header">
        <div>
          <p className="eyebrow">Peer-to-peer room</p>
          <h1>Chatter</h1>
          <p className="topic">Topic: {TOPIC}</p>
        </div>
        <div className="connection-status">
          <p className={`connection connection-${status.toLowerCase()}`}>
            <span aria-hidden="true" />
            {status}
          </p>
          <p className="network-stats" aria-label="Network status">
            <span title="Reachable circuit relay addresses for this node">
              {networkStats.relayAddresses} relay addresses
            </span>
            <span title="Connected peers">{networkStats.peers} peers</span>
            <span title={`Peers subscribed to ${TOPIC}`}>
              {networkStats.topicPeers} topic peers
            </span>
          </p>
        </div>
      </header>

      <section
        className="messages"
        ref={messagesRef}
        aria-label="Messages"
        aria-live="polite"
      >
        {messages.length === 0 ? (
          <p className="empty-state">No messages yet. Start the conversation.</p>
        ) : (
          messages.map((message) => (
            <article
              className={`message ${
                message.sender === peerId ? 'message-own' : ''
              }`}
              key={message.id}
            >
              <div className="message-meta">
                <span>
                  {message.sender === peerId
                    ? 'You'
                    : `${message.sender.slice(0, 12)}…`}
                </span>
                <time dateTime={new Date(message.timestamp).toISOString()}>
                  {new Date(message.timestamp).toLocaleTimeString()}
                </time>
              </div>
              <p>{message.text}</p>
            </article>
          ))
        )}
      </section>

      <form className="composer" onSubmit={sendMessage}>
        <label className="visually-hidden" htmlFor="message">
          Write a message
        </label>
        <input
          id="message"
          value={draft}
          onChange={(event) => setDraft(event.target.value)}
          placeholder="Write a message…"
          autoComplete="off"
          disabled={!ready}
        />
        <button type="submit" disabled={!ready || !draft.trim()}>
          Send
        </button>
      </form>

      <p className="status-message" role="status">
        {error}
      </p>
    </main>
  )
}

export default App
