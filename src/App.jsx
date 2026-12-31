import { useEffect, useRef, useState } from 'react'
import { createHelia } from 'helia'
import { bootstrapConfig, Libp2pOptions, localBootstrapConfig, LocalLibp2pOptions } from './libp2p-config.js'
import { IDBDatastore } from 'datastore-idb';
import { IDBBlockstore } from 'blockstore-idb';
import { CID } from 'multiformats/cid'
import * as raw from 'multiformats/codecs/raw'
import { sha256 } from 'multiformats/hashes/sha2'
import { peerIdFromString } from '@libp2p/peer-id'
import { multiaddr } from '@multiformats/multiaddr'
import {
  buildRandomTfjsModel,
  createTrainingSequences,
  decodeTokens,
  END_TOKEN,
  oneHotEncode,
  START_TOKEN,
  tokenizeWord,
  VOCAB_SIZE,
} from './tfjs-benchmark.js'

const TOPIC = '_messages._chatter'
const DISCOVERY_MARKER = '_chatter._peer-discovery._p2p._pubsub'
const PEER_EXCHANGE_TOPIC = '_chatter._peer-exchange._p2p._pubsub'
const TOPIC_SUBSCRIBER_TAG = 'chatter-topic-subscriber'
const TOPIC_SUBSCRIPTION_TIMEOUT = 5000
const DISCOVERY_BLOCK_REQUEST_TIMEOUT = 30000
const DISCOVERY_REFRESH_INTERVAL = 10000
const PEER_EXCHANGE_INTERVAL = 15000
const BOOTSTRAP_REDIAL_INTERVAL = 10000
const MAX_EXCHANGED_PEERS = 50
const MAX_ADDRESSES_PER_PEER = 12
const MAX_PEER_EXCHANGE_BYTES = 65536
const AI_REPLY_INTERVAL = 30000
const MODEL_ID = 'SmolLM2-360M-Instruct-q4f16_1-MLC'
const textEncoder = new TextEncoder()
const textDecoder = new TextDecoder()

localStorage.setItem('debug', 'libp2p:none')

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
  const [aiStatus, setAiStatus] = useState('Loading model')
  const [networkStats, setNetworkStats] = useState({
    relayAddresses: 0,
    peers: 0,
    topicPeers: 0,
  })
  const [error, setError] = useState('')
  const [ready, setReady] = useState(false)
  const [peerId, setPeerId] = useState('')
  const [showScrollButton, setShowScrollButton] = useState(false)
  const [tfjsStatus, setTfjsStatus] = useState('Loading TensorFlow.js')
  const [benchmarkRunning, setBenchmarkRunning] = useState(false)
  const [benchmarkResults, setBenchmarkResults] = useState([])
  const [benchmarkError, setBenchmarkError] = useState('')
  const messagesRef = useRef(null)
  const isAtBottomRef = useRef(true)
  const messageHistoryRef = useRef([])
  const pubsubRef = useRef(null)
  const peerIdRef = useRef('')
  const aiEngineRef = useRef(null)
  const tfjsRef = useRef(null)

  const isHttp = typeof window !== 'undefined' && window.location?.protocol === 'http:'
  const libp2pOptions = isHttp ? LocalLibp2pOptions : Libp2pOptions

  useEffect(() => {
    let disposed = false

    const initializeTfjs = async () => {
      try {
        const tf = await import('@tensorflow/tfjs')
        await tf.ready()
        if (!disposed) {
          tfjsRef.current = tf
          setTfjsStatus('Ready')
        }
      } catch (tfjsError) {
        if (!disposed) {
          console.error('Unable to initialize TensorFlow.js', tfjsError)
          setTfjsStatus('Unavailable')
          setBenchmarkError(
            `TensorFlow.js unavailable: ${tfjsError instanceof Error ? tfjsError.message : String(tfjsError)}`,
          )
        }
      }
    }

    void initializeTfjs()

    return () => {
      disposed = true
      tfjsRef.current = null
    }
  }, [])

  const appendMessage = (message) => {
    const history = [...messageHistoryRef.current, message]
    messageHistoryRef.current = history
    setMessages(history)
  }

  const updateMessageScrollState = () => {
    const element = messagesRef.current
    if (element == null) {
      return
    }

    const atBottom =
      element.scrollHeight - element.scrollTop - element.clientHeight <= 32
    isAtBottomRef.current = atBottom
    setShowScrollButton(!atBottom)
  }

  const scrollToLatestMessage = () => {
    const element = messagesRef.current
    if (element == null) {
      return
    }

    isAtBottomRef.current = true
    setShowScrollButton(false)
    element.scrollTo({ top: element.scrollHeight, behavior: 'smooth' })
  }

  useEffect(() => {
    let helia
    let pubsub
    let aiEngine
    let statsInterval
    let discoveryInterval
    let peerExchangeInterval
    let bootstrapRedialInterval
    let disposed = false
    let discoveryRequestRunning = false
    let peerExchangeRunning = false
    let bootstrapRedialRunning = false
    let aiReplyRunning = false
    let aiUnavailable = false
    let lastAiMessageSentAt = 0
    let canDial = false
    const pendingAiConversations = []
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
        console.log("skipping: ", peerIdString)
        return
      }

      console.log("dialing: ", peerIdString)

      queuedPeers.add(peerIdString)
      dialQueue.push(peerId)
      processDialQueue()
    }

    const handlePeerDiscovery = (event) => {
      queuePeerDial(event.detail.id)
    }

    const waitForAiReplyWindow = async () => {
      while (!disposed) {
        const remaining = AI_REPLY_INTERVAL - (Date.now() - lastAiMessageSentAt)
        if (remaining <= 0) {
          return true
        }

        await new Promise((resolve) =>
          setTimeout(resolve, Math.min(remaining, 1000)),
        )
      }

      return false
    }

    const processAiQueue = async () => {
      if (aiEngine == null || aiReplyRunning || disposed) {
        return
      }

      aiReplyRunning = true
      try {
        while (pendingAiConversations.length > 0 && !disposed) {
          const conversation = pendingAiConversations.shift()

          const history = conversation.map((message) => {
            if (message.isAiGenerated) {
              return { role: 'assistant', content: message.text }
            }

            const speaker =
              message.sender === peerIdRef.current ? 'You' : 'Peer'
            return {
              role: 'user',
              content: `${speaker}: ${message.text.slice(-200)}`,
            }
          })

          try {
            if (!(await waitForAiReplyWindow())) {
              break
            }

            const completion = await aiEngine.chat.completions.create({
              messages: [
                {
                  role: 'system',
                  content:
                    'You are a helpful participant in a peer-to-peer chat. Reply briefly and naturally to the conversation.',
                },
                ...history,
              ],
              max_tokens: 120,
              temperature: 0.7,
            })
            const response = completion.choices[0]?.message?.content?.trim()
            const activePubsub = pubsubRef.current
            if (!response || activePubsub == null || disposed) {
              continue
            }

            await activePubsub.publish(
              TOPIC,
              textEncoder.encode(
                JSON.stringify({
                  type: 'chatter-message',
                  text: response,
                  aiGenerated: false,
                }),
              ),
            )
            const timestamp = Date.now()
            lastAiMessageSentAt = timestamp
            appendMessage({
              id: `${peerIdRef.current}-${timestamp}-${Math.random()}`,
              sender: peerIdRef.current,
              text: response,
              timestamp,
              isAiGenerated: false,
            })
          } catch (generationError) {
            if (!disposed) {
              console.error('Unable to generate or publish an AI reply', generationError)
              setError(
                generationError instanceof Error
                  ? generationError.message
                  : String(generationError),
              )
            }
          }
        }
      } finally {
        aiReplyRunning = false
      }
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

      const payload = textDecoder.decode(message.data).trim()
      let text = payload
      let isAiGenerated = false
      try {
        const decoded = JSON.parse(payload)
        if (
          decoded?.type === 'chatter-message' &&
          typeof decoded.text === 'string'
        ) {
          text = decoded.text.trim()
          isAiGenerated = decoded.aiGenerated === true
        }
      } catch {
        // Existing peers send plain-text messages.
      }

      if (!text) {
        return
      }

      appendMessage({
        id: `${sender}-${Date.now()}-${Math.random()}`,
        sender,
        text,
        timestamp: Date.now(),
        isAiGenerated,
      })
      if (!aiUnavailable) {
        pendingAiConversations.push(messageHistoryRef.current.slice(-8))
        void processAiQueue()
      }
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

    async function redialBootstrapNodes() {
      const config = isHttp ? localBootstrapConfig : bootstrapConfig

      if (
        disposed ||
        helia == null ||
        bootstrapRedialRunning ||
        helia.libp2p.getPeers().length >= 5
      ) {
        return
      }

      const connectedPeerIds = new Set(
        helia.libp2p.getPeers().map((peerId) => peerId.toString()),
      )

      const addressesToDial = config.list.filter((address) => {
        const ma = multiaddr(address)
        const peerId = ma.getPeerId?.()
        if (!peerId) {
          return true
        }

        if (connectedPeerIds.has(peerId)) {
          return false
        }

        // Extra guard in case getPeers() lags behind an active connection
        return helia.libp2p.getConnections().every(
          (conn) => conn.remotePeer.toString() !== peerId,
        )
      })

      if (addressesToDial.length === 0) {
        return
      }

      bootstrapRedialRunning = true
      try {
        const results = await Promise.allSettled(
          addressesToDial.map((address) =>
            helia.libp2p.dial(multiaddr(address)),
          ),
        )
        results.forEach((result, index) => {
          if (result.status === 'rejected' && !disposed) {
            console.warn(
              `Unable to redial bootstrap node ${addressesToDial[index]}`,
              result.reason,
            )
          }
        })
      } finally {
        bootstrapRedialRunning = false
      }
    }

    const initializeModel = async () => {
      try {
        const { CreateMLCEngine } = await import('@mlc-ai/web-llm')
        const engine = await CreateMLCEngine(MODEL_ID, {
          initProgressCallback: ({ progress }) => {
            if (!disposed) {
              setAiStatus(`Loading model ${Math.round(progress * 100)}%`)
            }
          },
        })

        if (disposed) {
          await engine.unload()
          return
        }

        aiEngine = engine
        aiEngineRef.current = engine
        setAiStatus('Ready')
        void processAiQueue()
      } catch (modelError) {
        if (!disposed) {
          console.error('Unable to initialize the AI model', modelError)
          aiUnavailable = true
          pendingAiConversations.length = 0
          setAiStatus('Unavailable')
          setError(
            `AI model unavailable: ${modelError instanceof Error ? modelError.message : String(modelError)
            }`,
          )
        }
      }
    }

    const startNode = async () => {

      try {
        const datastore = new IDBDatastore('datastore')
        const blockstore = new IDBBlockstore('./blockstore')

        await datastore.open()
        await blockstore.open()

        helia = await createHelia({
          libp2p: libp2pOptions,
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
        helia.libp2p.addEventListener('peer:disconnect', redialBootstrapNodes)
        bootstrapRedialInterval = setInterval(
          redialBootstrapNodes,
          BOOTSTRAP_REDIAL_INTERVAL,
        )

        const updateNetworkStats = () => {
          console.log({
            addrs: helia.libp2p.getMultiaddrs().map(ma => ma.toString()),
            subs: pubsub.getSubscribers(TOPIC),
            peers: helia.libp2p.getPeers().map(p => p.toString()),
            topics: pubsub.getTopics()
          })
          setNetworkStats({
            relayAddresses: helia.libp2p
              .getMultiaddrs()
              .filter((address) => address.toString().includes('/p2p-circuit'))
              .length,
            peers: helia.libp2p.getPeers().length,
            topicPeers: pubsub.getSubscribers(TOPIC).length,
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
    void initializeModel()

    return () => {
      disposed = true
      dialQueue.length = 0
      queuedPeers.clear()
      pendingAiConversations.length = 0
      clearInterval(statsInterval)
      clearInterval(discoveryInterval)
      clearInterval(peerExchangeInterval)
      clearInterval(bootstrapRedialInterval)
      pubsub?.removeEventListener('message', handleMessage)
      pubsub?.removeEventListener(
        'subscription-change',
        handleSubscriptionChange,
      )
      pubsub?.unsubscribe(TOPIC)
      pubsub?.unsubscribe(PEER_EXCHANGE_TOPIC)
      pubsubRef.current = null

      if (aiEngine != null) {
        aiEngineRef.current = null
        void aiEngine.unload().catch((unloadError) => {
          console.error('Unable to unload the AI model', unloadError)
        })
      }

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
    if (messagesElement != null && isAtBottomRef.current) {
      messagesElement.scrollTop = messagesElement.scrollHeight
    }
    updateMessageScrollState()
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
      appendMessage({
        id: `${peerIdRef.current}-${timestamp}-${Math.random()}`,
        sender: peerIdRef.current,
        text,
        timestamp,
      })
      setDraft('')
      setError('')
    } catch (publishError) {
      setError(
        publishError instanceof Error ? publishError.message : String(publishError),
      )
    }
  }

  const runTfjsBenchmark = async () => {
    const engine = aiEngineRef.current
    const tf = tfjsRef.current

    if (engine == null || tf == null || benchmarkRunning) {
      return
    }

    setBenchmarkRunning(true)
    setBenchmarkError('')
    setBenchmarkResults([])

    try {
      const completion = await engine.chat.completions.create({
        messages: [
          {
            role: 'system',
            content:
              'Return only exactly 100 random English words. Duplicates are allowed. Put one word on each line with no numbering, punctuation, or explanation.',
          },
          {
            role: 'user',
            content: 'Generate the 100 random words now.',
          },
        ],
        temperature: 1.1,
        max_tokens: 1200,
      })
      const content = completion.choices?.[0]?.message?.content ?? ''
      const words = content.match(/[a-z]+/gi)?.slice(0, 100) ?? []

      if (words.length !== 100) {
        throw new Error(
          `The local model returned ${words.length} words; exactly 100 are required.`,
        )
      }

      const testIndices = new Set()
      while (testIndices.size < 10) {
        testIndices.add(Math.floor(Math.random() * words.length))
      }
      const trainingWords = words.filter((_, index) => !testIndices.has(index))
      const testWords = [...testIndices].map((index) => words[index])
      const trainingGroups = new Map()
      trainingWords.forEach((word) => {
        const sequences = createTrainingSequences(word)
        const group = trainingGroups.get(sequences.encoder.length) ?? []
        group.push(sequences)
        trainingGroups.set(sequences.encoder.length, group)
      })
      const results = []

      for (let index = 0; index < 3; index += 1) {
        const startedAt = performance.now()
        const { model, architecture } = buildRandomTfjsModel(tf)

        try {
          for (const group of trainingGroups.values()) {
            const encoderInputs = tf.tensor3d(
              group.map(({ encoder }) => oneHotEncode(encoder)),
            )
            const decoderInputs = tf.tensor3d(
              group.map(({ decoderInput }) => oneHotEncode(decoderInput)),
            )
            const targets = tf.tensor3d(
              group.map(({ target }) => oneHotEncode(target)),
            )

            try {
              await model.fit([encoderInputs, decoderInputs], targets, {
                epochs: 25,
                batchSize: Math.min(16, group.length),
                shuffle: true,
                verbose: 0,
              })
            } finally {
              encoderInputs.dispose()
              decoderInputs.dispose()
              targets.dispose()
            }
          }

          const predictions = []
          for (const word of testWords) {
            const encoderTokens = [...tokenizeWord(word), END_TOKEN]
            const encoderInput = tf.tensor3d([
              oneHotEncode(encoderTokens),
            ])
            const decoderTokens = [START_TOKEN]
            const maxOutputLength = Math.max(32, encoderTokens.length * 2)

            try {
              for (let step = 0; step < maxOutputLength; step += 1) {
                const decoderInput = tf.tensor3d([
                  oneHotEncode(decoderTokens),
                ])
                let output
                try {
                  output = model.predict([encoderInput, decoderInput])
                  const probabilities = await output.data()
                  const lastStepOffset =
                    (decoderTokens.length - 1) * VOCAB_SIZE
                  let nextToken = 0
                  for (let token = 1; token < VOCAB_SIZE; token += 1) {
                    if (
                      probabilities[lastStepOffset + token] >
                      probabilities[lastStepOffset + nextToken]
                    ) {
                      nextToken = token
                    }
                  }
                  if (nextToken === END_TOKEN || nextToken === START_TOKEN) {
                    break
                  }
                  decoderTokens.push(nextToken)
                } finally {
                  decoderInput.dispose()
                  output?.dispose()
                }
              }
              predictions.push(decodeTokens(decoderTokens.slice(1)))
            } finally {
              encoderInput.dispose()
            }
          }

          results.push({
            name: `Model ${index + 1}`,
            architecture,
            durationMs: performance.now() - startedAt,
            predictions: testWords.map((word, wordIndex) => ({
              word,
              predicted: predictions[wordIndex],
              correct:
                predictions[wordIndex] ===
                word.toLowerCase().replace(/[^a-z]/g, ''),
            })),
          })
        } finally {
          model.dispose()
        }
      }

      setBenchmarkResults(results)
    } catch (benchmarkRunError) {
      console.error('Unable to complete the TensorFlow.js benchmark', benchmarkRunError)
      setBenchmarkError(
        benchmarkRunError instanceof Error
          ? benchmarkRunError.message
          : String(benchmarkRunError),
      )
    } finally {
      setBenchmarkRunning(false)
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
            <span title="Local WebLLM model status">AI: {aiStatus}</span>
            <span title="TensorFlow.js status">TF.js: {tfjsStatus}</span>
          </p>
        </div>
      </header>

      <div className="messages-container">
        <section
          className="messages"
          ref={messagesRef}
          onScroll={updateMessageScrollState}
          aria-label="Messages"
          aria-live="polite"
        >
          <section className="benchmark" aria-labelledby="benchmark-title">
            <div className="benchmark-heading">
              <div>
                <h2 id="benchmark-title">Random model benchmark</h2>
                <p>
                  Train on 90 words; test variable-length character reconstruction
                  on 10 held-out words.
                </p>
              </div>
              <button
                type="button"
                onClick={runTfjsBenchmark}
                disabled={
                  benchmarkRunning || aiStatus !== 'Ready' || tfjsStatus !== 'Ready'
                }
              >
                {benchmarkRunning ? 'Running…' : 'Run benchmark'}
              </button>
            </div>
            {benchmarkError && (
              <p className="benchmark-error" role="alert">
                {benchmarkError}
              </p>
            )}
            {benchmarkResults.length > 0 && (
              <>
                <div className="benchmark-table-wrapper">
                  <table>
                    <caption>Variable-length LSTM autoencoder performance</caption>
                    <thead>
                      <tr>
                        <th scope="col">Model</th>
                        <th scope="col">Encoder → decoder</th>
                        <th scope="col">Time</th>
                        <th scope="col">Accuracy</th>
                      </tr>
                    </thead>
                    <tbody>
                      {benchmarkResults.map((result) => {
                        const correct = result.predictions.filter(
                          (prediction) => prediction.correct,
                        ).length
                        return (
                          <tr key={result.name}>
                            <th scope="row">{result.name}</th>
                            <td>{result.architecture}</td>
                            <td>{(result.durationMs / 1000).toFixed(2)} s</td>
                            <td>
                              {correct}/{result.predictions.length} exact words
                            </td>
                          </tr>
                        )
                      })}
                    </tbody>
                  </table>
                </div>
                <div className="benchmark-table-wrapper">
                  <table>
                    <caption>Reconstructions for the 10 held-out words</caption>
                    <thead>
                      <tr>
                        <th scope="col">Input word</th>
                        {benchmarkResults.map((result) => (
                          <th scope="col" key={result.name}>
                            {result.name}
                          </th>
                        ))}
                      </tr>
                    </thead>
                    <tbody>
                      {benchmarkResults[0].predictions.map((prediction, index) => (
                        <tr key={`${prediction.word}-${index}`}>
                          <th scope="row">{prediction.word}</th>
                          {benchmarkResults.map((result) => {
                            const modelPrediction = result.predictions[index]
                            return (
                              <td
                                key={result.name}
                                className={
                                  modelPrediction.correct
                                    ? 'prediction-correct'
                                    : 'prediction-incorrect'
                                }
                              >
                                {modelPrediction.predicted || '(empty)'}
                              </td>
                            )
                          })}
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              </>
            )}
          </section>
          {messages.length === 0 ? (
            <p className="empty-state">No messages yet. Start the conversation.</p>
          ) : (
            messages.map((message) => (
              <article
                className={`message ${message.sender === peerId ? 'message-own' : ''
                  }`}
                key={message.id}
              >
                <div className="message-meta">
                  <span>
                    {message.sender === peerId
                      ? message.isAiGenerated
                        ? 'You (AI)'
                        : 'You'
                      : `${message.sender.slice(0, 12)}…${message.isAiGenerated ? ' (AI)' : ''
                      }`}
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
        {showScrollButton && (
          <button
            type="button"
            className="scroll-to-latest"
            onClick={scrollToLatestMessage}
          >
            Scroll to latest
          </button>
        )}
      </div>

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