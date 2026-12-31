import { gossipsub } from "@libp2p/gossipsub";
import { autoNAT } from "@libp2p/autonat";
import { dcutr } from "@libp2p/dcutr";
import { pubsubPeerDiscovery } from "@libp2p/pubsub-peer-discovery";
import { identify, identifyPush } from "@libp2p/identify";
import { kadDHT, removePublicAddressesMapper } from "@libp2p/kad-dht";
import { ping } from "@libp2p/ping";
import { ipnsSelector } from "ipns/selector";
import { ipnsValidator } from "ipns/validator";
import { circuitRelayTransport } from "@libp2p/circuit-relay-v2";
import { webTransport } from '@libp2p/webtransport'
import { webRTC, webRTCDirect } from "@libp2p/webrtc";
import { webSockets } from "@libp2p/websockets";
import { noise } from "@libp2p/noise";
import { yamux } from "@libp2p/yamux";
import { bootstrap } from "@libp2p/bootstrap";

// standard public bootstrap nodes
export const bootstrapConfig = {
  list: [
    "/dnsaddr/bootstrap.libp2p.io/p2p/QmNnooDu7bfjPFoTZYxMNLWUQJyrVwtbZg5gBMjTezGAJN",
    "/dnsaddr/bootstrap.libp2p.io/p2p/QmbLHAnMoJPWSCR5Zhtx6BHJX9KiKNN6tpvbUcqanj75Nb",
    "/dnsaddr/bootstrap.libp2p.io/p2p/QmcZf59bWwK5XFi76CZX8cbJ4BhTzzA3gU1ZjYZcYW3dwt",
    "/dnsaddr/va1.bootstrap.libp2p.io/p2p/12D3KooWKnDdG3iXw9eTFijk3EWSunZcFi54Zka4wmtqtt6rPxc8",
    "/ip4/104.131.131.82/tcp/4001/p2p/QmaCpDMGvV2BGHeYERUEnRQAwe3N8SzbUtfsmvsqQLuvuJ",
  ],
};

export const localBootstrapConfig = {
  list: [
    "/ip4/127.0.0.1/tcp/9001/ws/p2p/12D3KooWRAf9jBzt3gnzDHmnWE3DTMbr7Kr5vbWeqzDD8Dc1EWs4",
  ]
}

export const Libp2pOptions = {
  addresses: {
    listen: [
      "/webrtc",
      // reserve 3 different relay nodes
      "/p2p-circuit",
      "/p2p-circuit",
      "/p2p-circuit",
    ],
  },
  transports: [
    circuitRelayTransport({ reservationConcurrency: 1 }),
    webRTCDirect(),
    webRTC(),
    webSockets(),
  ],
  connectionEncrypters: [noise()],
  streamMuxers: [yamux()],
  peerStore: {
    persistence: true,
    threshold: 1,
  },
  connectionManager: {
    maxParallelDials: 8,
    maxPeerAddrsToDial: 200,
    dialTimeout: 60000,
    inboundUpgradeTimeout: 30000,
  },
  peerDiscovery: [
    bootstrap(bootstrapConfig),
    pubsubPeerDiscovery({
      interval: 10000,
      topics: [
        '_chatter._peer-discovery._p2p._pubsub',
        '_peer-discovery._p2p._pubsub',
      ]
    }),
  ],
  services: {
    autoNAT: autoNAT(),
    dcutr: dcutr(),
    dht: kadDHT({
      clientMode: false, // allow server mode
      querySelfInterval: 1000,
      validators: {
        ipns: ipnsValidator,
      },
      selectors: {
        ipns: ipnsSelector,
      },
    }),
    identify: identify({
      runOnLimitedConnection: false,
      maxMessageSize: 327680,
      timeout: 10000,
    }),
    identifyPush: identifyPush(),
    ping: ping(),
    pubsub: gossipsub({
      allowPublishToZeroTopicPeers: true,
      scoreParams: {
        topics: { "_chatter._peer-discovery._p2p._pubsub": 100 },
      },
    }),
  },
};

export const LocalLibp2pOptions = {

  addresses: {
    listen: [
      "/webrtc",
      "/p2p-circuit",
    ],
  },

  connectionManager: {
    minConnections: 5,
  },

  connectionEncrypters: [noise()],
  streamMuxers: [yamux()],
  transports: [
      webSockets(),
      webTransport(),
      webRTC(),
      circuitRelayTransport(),
    ],
  peerStore: {
    persistence: false,
  },
  connectionGater: {
    // Localhost/LAN testing only; remove or tighten for production
    denyDialMultiaddr: async () => false, // async (ma) => !isLocalhost(ma),
  },
  peerDiscovery: [
    bootstrap(localBootstrapConfig),
    pubsubPeerDiscovery({
      interval: 10000,
      topics: [
        '_chatter._peer-discovery._p2p._pubsub'
      ]
    }),
  ],
  services: {
    identify: identify(),
    identifyPush: identifyPush(),
    pubsub: gossipsub({
      allowPublishToZeroTopicPeers: true,
    }),
    ping: ping(),
    dht: kadDHT({
      clientMode: false, // allow server mode
      querySelfInterval: 1000,
      peerInfoMapper: removePublicAddressesMapper,
      validators: {
        ipns: ipnsValidator,
      },
      selectors: {
        ipns: ipnsSelector,
      },
    }),
  }
}
