import { noise } from '@libp2p/noise'
import { yamux } from '@libp2p/yamux'
import { autoNAT } from '@libp2p/autonat'
import { circuitRelayServer } from '@libp2p/circuit-relay-v2'
import { identify } from '@libp2p/identify'
import { webSockets } from '@libp2p/websockets'
import { tcp } from '@libp2p/tcp'
import { createLibp2p } from 'libp2p'
import { generateKeyPairFromSeed } from '@libp2p/crypto/keys'
import { sha256 } from 'multiformats/hashes/sha2'
import { gossipsub } from '@libp2p/gossipsub'
import { pubsubPeerDiscovery } from '@libp2p/pubsub-peer-discovery'
import { kadDHT, removePublicAddressesMapper } from '@libp2p/kad-dht'
import { ping } from '@libp2p/ping'

async function main() {
  const secret = new TextEncoder().encode('local-chatter-relay')
  const hash = await sha256.digest(secret)
  const seed = hash.digest
  const privateKey = await generateKeyPairFromSeed('Ed25519', seed)

  const node = await createLibp2p({
    privateKey,
    addresses: {
      listen: [
        '/ip4/0.0.0.0/tcp/9001/ws',
        '/ip4/0.0.0.0/tcp/9002',
      ],
    },
    transports: [
      webSockets(),
      tcp(),
    ],
    connectionEncrypters: [noise()],
    streamMuxers: [yamux()],
    services: {
      identify: identify(),
      autoNat: autoNAT(),
      relay: circuitRelayServer(),
      pubsub: gossipsub({ doPX: true }),
      ping: ping(),
      dht: kadDHT({
        clientMode: false, // Forces server mode to store records & answer queries
        peerInfoMapper: removePublicAddressesMapper,
      })
    },
    peerDiscovery: [
      pubsubPeerDiscovery({
        interval: 10000,
        topics: [
          '_chatter._peer-discovery._p2p._pubsub',
        ]
      })
    ]
  })

  node.services.pubsub.subscribe('_chatter._peer-exchange._p2p._pubsub')

  node.start()

  node.addEventListener('peer:connect', (evt) => {
    console.log(`[connect] ${evt.detail.toString()}`)
  })

  node.addEventListener('peer:disconnect', (evt) => {
    console.log(`[disconnect] ${evt.detail.toString()}`)
  })

  node.addEventListener('connection:open', (evt) => {
    const conn = evt.detail
    console.log(`[conn:open] ${conn.remotePeer.toString()} via ${conn.remoteAddr.toString()}`)
  })

  console.log(`Node started with id ${node.peerId.toString()}`)
  console.log('Listening on:')
  for (const ma of node.getMultiaddrs()) {
    console.log(ma.toString())
  }
}

main().catch((err) => {
  console.error(err)
})