import { noise } from '@libp2p/noise'
import { yamux } from '@libp2p/yamux'
import { circuitRelayServer } from '@libp2p/circuit-relay-v2'
import { identify } from '@libp2p/identify'
import { webSockets } from '@libp2p/websockets'
import { createLibp2p } from 'libp2p'

function getReservedPeerIds (relayService) {
  // Exact field names vary across @libp2p/circuit-relay-v2 releases
  const reservations =
    relayService?.reservations ??
    relayService?.server?.reservations

  if (!reservations) {
    return null
  }

  if (reservations instanceof Map) {
    return [...reservations.keys()].map((id) => id.toString())
  }

  if (Array.isArray(reservations)) {
    return reservations
      .map((entry) => entry?.peerId?.toString?.() ?? entry?.toString?.())
      .filter(Boolean)
  }

  return null
}

async function main () {
  const node = await createLibp2p({
    addresses: {
      listen: ['/ip4/0.0.0.0/tcp/9001/ws']
    },
    transports: [
      webSockets()
    ],
    connectionEncrypters: [
      noise()
    ],
    streamMuxers: [
      yamux()
    ],
    services: {
      identify: identify(),
      relay: circuitRelayServer()
    }
  })

  node.addEventListener('peer:connect', (evt) => {
    console.log(`[connect] ${evt.detail.toString()}`)
  })

  node.addEventListener('peer:disconnect', (evt) => {
    console.log(`[disconnect] ${evt.detail.toString()}`)
  })

  const seenReservations = new Set()
  const pollInterval = setInterval(() => {
    const reservedPeers = getReservedPeerIds(node.services.relay)
    if (!reservedPeers) {
      return
    }

    const currentSet = new Set(reservedPeers)

    for (const peerId of currentSet) {
      if (!seenReservations.has(peerId)) {
        seenReservations.add(peerId)
        console.log(`[relay-reservation] ${peerId}/p2p-circuit`)
      }
    }

    for (const peerId of seenReservations) {
      if (!currentSet.has(peerId)) {
        seenReservations.delete(peerId)
        console.log(`[relay-reservation-expired] ${peerId}`)
      }
    }
  }, 2000)

  pollInterval.unref?.()

  console.log(`Node started with id ${node.peerId.toString()}`)
  console.log('Listening on:')
  for (const ma of node.getMultiaddrs()) {
    console.log(ma.toString())
  }
}

main().catch((err) => {
  console.error(err)
})