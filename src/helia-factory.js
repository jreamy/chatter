import { createHelia } from 'helia'
import { MemoryBlockstore } from 'blockstore-core'
import { IDBDatastore } from 'datastore-idb'
import { IDBBlockstore } from 'blockstore-idb'
import { MemoryDatastore } from 'datastore-core'
import * as raw from 'multiformats/codecs/raw'

export const CHAT_TOPIC = '_messages._chatter'
export const PEER_EXCHANGE_TOPIC = '_chatter._peer-exchange._p2p._pubsub'

export async function createHeliaNode(libp2p) {
  const hasIndexedDB = typeof indexedDB !== 'undefined'
  const datastore = hasIndexedDB
    ? new IDBDatastore('datastore')
    : new MemoryDatastore()
  const blockstore = hasIndexedDB
    ? new IDBBlockstore('./blockstore')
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

  const dht = helia.libp2p.services.dht
  dht?.setMode('server')

  const pubsub = helia.libp2p.services.pubsub
  pubsub.subscribe(CHAT_TOPIC)
  pubsub.subscribe(PEER_EXCHANGE_TOPIC)

  return helia
}
