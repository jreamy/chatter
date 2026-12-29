import { useEffect, useRef, useState } from 'react'
import { createHelia } from 'helia'
import { Libp2pOptions } from './libp2p-config.js'
import { IDBDatastore } from 'datastore-idb';
import { IDBBlockstore } from 'blockstore-idb';

const TOPIC = '_messages._chatter'
const DISCOVERY_TOPIC = '_chatter._peer-discovery._p2p._pubsub'
const textEncoder = new TextEncoder()
const textDecoder = new TextDecoder()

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
    let disposed = false
    let canDial = false
    let activeDials = 0
    const maxConcurrentDials = 4
    const dialQueue = []
    const queuedPeers = new Set()
    const dialingPeers = new Set()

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
          .catch((dialError) => {
            if (!disposed) {
              console.warn(`Unable to connect to peer ${peerIdString}`, dialError)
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
        })
        helia.libp2p.addEventListener('peer:discovery', handlePeerDiscovery)
        await helia.start()

        if (disposed) {
          helia.libp2p.removeEventListener('peer:discovery', handlePeerDiscovery)
          await helia.stop()
          return
        }

        peerIdRef.current = helia.libp2p.peerId.toString()
        setPeerId(peerIdRef.current)
        canDial = true
        const knownPeers = await helia.libp2p.peerStore.all()
        knownPeers.forEach((peer) => queuePeerDial(peer.id))
        processDialQueue()

        pubsub = helia.libp2p.services.pubsub
        pubsub.addEventListener('message', handleMessage)
        pubsub.subscribe(TOPIC)
        pubsubRef.current = pubsub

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
      pubsub?.removeEventListener('message', handleMessage)
      pubsub?.unsubscribe(TOPIC)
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
