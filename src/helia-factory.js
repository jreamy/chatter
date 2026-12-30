import { createHelia } from 'helia'
import * as raw from 'multiformats/codecs/raw'
import { Libp2pOptions } from './libp2p-config.js'

export function createHeliaNode({
  datastore,
  blockstore,
  libp2p = Libp2pOptions,
} = {}) {
  return createHelia({
    libp2p,
    datastore,
    blockstore,
    codecs: [raw],
  })
}
