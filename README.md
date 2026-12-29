# Chatter

A browser-based peer-to-peer chat that uses Helia and libp2p GossipSub.

```sh
npm install
npm run dev
```

The app subscribes to the `_messages._chatter` topic. libp2p transports,
discovery, and services are configured in `src/libp2p-config.js`.

Peers exchange addresses for connected chat-topic subscribers over a separate
GossipSub topic. The app periodically refreshes discovery-block provider lookup
to help peers find one another through the DHT.
