import { createHelia } from 'helia'
import { MemoryBlockstore } from 'blockstore-core'
import { IDBDatastore } from 'datastore-idb'
import { IDBBlockstore } from 'blockstore-idb'
import { MemoryDatastore } from 'datastore-core'
import { CID } from 'multiformats/cid'
import * as raw from 'multiformats/codecs/raw'
import { sha256 } from 'multiformats/hashes/sha2'

export const TOPIC = '_messages._chatter'
export const TOPIC_SUBSCRIBER_TAG = 'chatter-topic-subscriber'
export const TOPIC_SUBSCRIPTION_TIMEOUT = 5000
export const PEER_EXCHANGE_TOPIC = '_chatter._peer-exchange._p2p._pubsub'
export const DISCOVERY_MARKER = '_chatter._peer-discovery._p2p._pubsub'
export const DISCOVERY_BLOCK_REQUEST_TIMEOUT = 30000
export const DISCOVERY_REFRESH_INTERVAL = 60000
export const PEER_EXCHANGE_INTERVAL = 15000
export const MAX_EXCHANGED_PEERS = 50
export const MAX_ADDRESSES_PER_PEER = 30
export const MAX_PEER_EXCHANGE_BYTES = 65536

export async function createHeliaNode(libp2p) {
  const hasIndexedDB = typeof indexedDB !== 'undefined'
  const datastore = hasIndexedDB
    ? new IDBDatastore('datastore')
    : new MemoryDatastore()
  const blockstore = hasIndexedDB
    ? new IDBBlockstore('blockstore')
    : new MemoryBlockstore()

  if (hasIndexedDB) {
    await datastore.open()
    await blockstore.open()
  }

  const helia = await createHelia({
    libp2p,
    datastore,
    blockstore,
    codecs: [raw],
  })

  await helia.start()
  
  // helia.libp2p.addEventListener('peer:discovery', (evt) => {
  //   console.log('[discovery]', evt.detail.id.toString(), evt.detail.multiaddrs.map((m) => m.toString()))
  // })

  // helia.libp2p.addEventListener('peer:connect', (evt) => {
  //   console.log('[connect]', evt.detail.toString())
  // })

  const selfIdString = helia.libp2p.peerId.toString()
  const dht = helia.libp2p.services.dht
  dht?.setMode('server')

  const pubsub = helia.libp2p.services.pubsub

  let discoveryInterval
  let peerExchangeInterval
  let activeDials = 0
  let discoveryRequestRunning = false
  let peerExchangeRunning = false
  const maxConcurrentDials = 4
  const dialQueue = []
  const queuedPeers = new Set()
  const dialingPeers = new Set()
  const subscriptionChecks = new Map()
  const hasGossipSubStream = (peerId) =>
    helia.libp2p
      .getConnections(peerId)
      .some((connection) =>
        connection.streams.some((stream) => stream.protocol.includes('meshsub')),
      )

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

    while (Date.now() < deadline) {
      console.log({"checking": "checking", subs: pubsub.getSubscribers(TOPIC)})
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

  const processDialQueue = () => {
    if (helia == null) {
      return
    }

    while (activeDials < maxConcurrentDials && dialQueue.length > 0) {
      const peerId = dialQueue.shift()
      const peerIdString = peerId.toString()
      queuedPeers.delete(peerIdString)

      if (
        peerIdString === selfIdString ||
        dialingPeers.has(peerIdString) ||
        hasGossipSubStream(peerId)
      ) {
        continue
      }

      dialingPeers.add(peerIdString)
      activeDials += 1
      void helia.libp2p
        .dial(peerId)
        .then(() => verifyTopicSubscription(peerId))
        .catch((dialError) => {
          console.warn(
            `Unable to connect to or verify topic subscription for peer ${peerIdString}`,
            dialError,
          )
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
      peerIdString === selfIdString ||
      queuedPeers.has(peerIdString) ||
      dialingPeers.has(peerIdString) ||
      hasGossipSubStream(peerId)
    ) {
      console.log("skipping: ", peerIdString)
      return
    }

    console.log("dialing: ", peerIdString)
    queuedPeers.add(peerIdString)
    dialQueue.push(peerId)
    processDialQueue()
  }

  const textEncoder = new TextEncoder()
  // const textDecoder = new TextDecoder()

  const block = textEncoder.encode(DISCOVERY_MARKER)
  const cid = CID.createV1(raw.code, await sha256.digest(block))

  const pinDiscoveryBlock = async () => {
    await helia.blockstore.put(cid, block)
    if (!(await helia.pins.isPinned(cid))) {
      for await (const _ of helia.pins.add(cid)) {
        // Consume the pin operation to completion.
      }
    }
    await helia.routing.provide(cid)
    console.log(`pinned: ${cid}`)
  }

  const requestDiscoveryBlock = async () => {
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

  const runDiscoveryRequest = async () => {
    if (discoveryRequestRunning) {
      return
    }

    discoveryRequestRunning = true
    try {
      await requestDiscoveryBlock(helia, queuePeerDial)
    } catch (blockError) {
      console.error('Unable to refresh discovery block providers', blockError)
    } finally {
      discoveryRequestRunning = false
    }
  }

  const publishPeerExchange = async () => {
    if (pubsub == null || peerExchangeRunning) {
      return
    }

    peerExchangeRunning = true
    try {
      const peers = [{
          id: selfIdString,
          multiaddrs: helia.libp2p.getMultiaddrs().map(ma => ma.toString()),
      }]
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

      if (peers.length > 0) {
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

  const handlePeerDiscovery = (event) => {
    queuePeerDial(event.detail.id)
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
          console.warn(
            `Unable to disconnect non-subscriber ${peerId.toString()}`,
            hangUpError,
          )
        })
      }
    }
  }

  helia.libp2p.addEventListener('peer:discovery', handlePeerDiscovery)
  pubsub.addEventListener('subscription-change', handleSubscriptionChange)
  pubsub.getSubscribers(TOPIC).forEach((subscriber) => {
    void updateSubscriberTag(subscriber, true)
  })
  pubsub.subscribe(TOPIC)
  pubsub.subscribe(PEER_EXCHANGE_TOPIC)

  if (dht != null) {
    void pinDiscoveryBlock().catch((error) => {
      console.error('Unable to pin the discovery marker block', error)
    })
    void runDiscoveryRequest()
    discoveryInterval = setInterval(() => {
      void runDiscoveryRequest()
    }, DISCOVERY_REFRESH_INTERVAL)
  }
  void publishPeerExchange()
  peerExchangeInterval = setInterval(() => {
    void publishPeerExchange()
  }, PEER_EXCHANGE_INTERVAL)

  const stop = async () => {
    dialQueue.length = 0
    queuedPeers.clear()
    clearInterval(discoveryInterval)
    clearInterval(peerExchangeInterval)
    pubsub?.removeEventListener(
      'subscription-change',
      handleSubscriptionChange,
    )
    pubsub?.unsubscribe(TOPIC)
    pubsub?.unsubscribe(PEER_EXCHANGE_TOPIC)
    helia.libp2p.removeEventListener('peer:discovery', handlePeerDiscovery)
    await helia.stop()
  }

  return {
    helia,
    pubsub,
    queuePeerDial,
    stop,
  }
}
