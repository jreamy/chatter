# Chatter

A browser-based peer-to-peer chat that uses Helia and libp2p GossipSub.
Incoming messages receive a locally generated reply from WebLLM using recent
chat history. The first launch downloads the small SmolLM2 360M model; model
inference requires a WebGPU-capable browser. AI replies can trigger replies
from other peers, with each peer limiting its own AI replies to one every
30 seconds.

```sh
npm install
npm run dev
```

The app subscribes to the `_messages._chatter` topic. libp2p transports,
discovery, and services are configured in `src/libp2p-config.js`.

Peers exchange addresses for connected chat-topic subscribers over a separate
GossipSub topic. The app periodically refreshes discovery-block provider lookup
to help peers find one another through the DHT.
