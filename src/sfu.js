const dgram = require("dgram");

class SfuRouter {
  constructor(mediaPort = 10000) {
    this.mediaPort = mediaPort;
    this.udpServer = dgram.createSocket("udp4");

    this.rooms = new Map();

    this.publishers = new Map();

    this.subscribers = new Map();

    this.clientAddresses = new Map();

    this.stats = {
      packetsReceived: 0,
      packetsForwarded: 0,
      bytesReceived: 0,
      bytesForwarded: 0,
    };

    this._setupUdpServer();
  }

  _setupUdpServer() {
    this.udpServer.on("message", (buffer, rinfo) => {
      this._handleMediaPacket(buffer, rinfo);
    });

    this.udpServer.on("error", (err) => {
      console.error(`[SFU] UDP server error:`, err.message);
    });

    this.udpServer.on("listening", () => {
      const address = this.udpServer.address();
      console.log(`[SFU] Media relay listening on udp://${address.address}:${address.port}`);
    });
  }

  start() {
    return new Promise((resolve, reject) => {
      this.udpServer.once("error", reject);
      this.udpServer.bind(this.mediaPort, () => {
        this.udpServer.removeListener("error", reject);
        resolve();
      });
    });
  }

  stop() {
    this.udpServer.close();
    this.rooms.clear();
    this.publishers.clear();
    this.subscribers.clear();
    this.clientAddresses.clear();
  }

  _handleMediaPacket(buffer, rinfo) {
    const senderId = this._identifySender(rinfo);
    if (!senderId) {
      return;
    }

    this.stats.packetsReceived++;
    this.stats.bytesReceived += buffer.length;

    const publisherInfo = this.publishers.get(senderId);
    if (!publisherInfo) {
      return;
    }

    const { roomId } = publisherInfo;
    const roomRoutes = this.rooms.get(roomId);
    if (!roomRoutes) {
      return;
    }

    const subscribers = roomRoutes.get(senderId);
    if (!subscribers || subscribers.size === 0) {
      return;
    }

    for (const subId of subscribers) {
      const subInfo = this.subscribers.get(subId);
      if (!subInfo) continue;

      const subAddr = this.clientAddresses.get(subId);
      if (!subAddr) continue;

      try {
        this.udpServer.send(buffer, subAddr.port, subAddr.address);
        this.stats.packetsForwarded++;
        this.stats.bytesForwarded += buffer.length;
      } catch (err) {
        console.error(`[SFU] Forward error to ${subId}:`, err.message);
      }
    }
  }

  _identifySender(rinfo) {
    for (const [clientId, addr] of this.clientAddresses) {
      if (addr.address === rinfo.address && addr.port === rinfo.port) {
        return clientId;
      }
    }
    return null;
  }

  onClientJoined(clientId, roomId) {
    if (!this.rooms.has(roomId)) {
      this.rooms.set(roomId, new Map());
    }
    console.log(`[SFU] Client ${clientId} joined room ${roomId}, routing table ready`);
  }

  handlePublishOffer(clientId, roomId, sdp) {
    this.publishers.set(clientId, {
      clientId,
      roomId,
      sdp,
      createdAt: Date.now(),
    });

    if (!this.rooms.has(roomId)) {
      this.rooms.set(roomId, new Map());
    }

    const roomRoutes = this.rooms.get(roomId);
    if (!roomRoutes.has(clientId)) {
      roomRoutes.set(clientId, new Set());
    }

    console.log(`[SFU] Registered publisher ${clientId} in room ${roomId}`);

    return {
      sdp: this._generateSfuAnswer(clientId, "publish", sdp),
    };
  }

  handlePublishAnswer(clientId, roomId, sdp) {
    const publisher = this.publishers.get(clientId);
    if (publisher) {
      publisher.answerSdp = sdp;
      console.log(`[SFU] Publish connection established for ${clientId}`);
    }
  }

  createSubscribeOffer(publisherId, subscriberId, roomId) {
    this.subscribers.set(subscriberId, {
      clientId: subscriberId,
      roomId,
      subscribingTo: publisherId,
      createdAt: Date.now(),
    });

    const roomRoutes = this.rooms.get(roomId);
    if (roomRoutes) {
      const subscribers = roomRoutes.get(publisherId);
      if (subscribers) {
        subscribers.add(subscriberId);
      }
    }

    console.log(
      `[SFU] Created subscribe route: ${publisherId} -> ${subscriberId} in room ${roomId}`
    );

    return {
      sdp: this._generateSfuAnswer(subscriberId, "subscribe", null),
    };
  }

  handleSubscribeOffer(clientId, roomId, msg) {
    console.log(`[SFU] Subscriber ${clientId} sent offer for publisher ${msg.publisherId}`);
  }

  handleSubscribeAnswer(subscriberId, publisherId, roomId, sdp) {
    const sub = this.subscribers.get(subscriberId);
    if (sub) {
      sub.answerSdp = sdp;
      console.log(
        `[SFU] Subscribe connection established: ${subscriberId} <-> ${publisherId}`
      );
    }
  }

  handleIceCandidate(clientId, roomId, candidate, direction) {
    if (candidate && candidate.address && candidate.port) {
      this.clientAddresses.set(clientId, {
        address: candidate.address,
        port: candidate.port,
      });
      console.log(
        `[SFU] ICE candidate for ${clientId} (${direction}): ${candidate.address}:${candidate.port}`
      );
    }
  }

  registerClientAddress(clientId, address, port) {
    this.clientAddresses.set(clientId, { address, port });
  }

  onClientLeaving(clientId, roomId) {
    this._removePublisherRoutes(clientId, roomId);
    this._removeSubscriberRoutes(clientId, roomId);

    this.publishers.delete(clientId);
    this.subscribers.delete(clientId);
    this.clientAddresses.delete(clientId);

    if (this.rooms.has(roomId)) {
      const roomRoutes = this.rooms.get(roomId);
      let hasAnyRoute = false;
      for (const [, subs] of roomRoutes) {
        if (subs.size > 0) {
          hasAnyRoute = true;
          break;
        }
      }
      if (!hasAnyRoute && roomRoutes.size === 0) {
        this.rooms.delete(roomId);
      }
    }

    console.log(
      `[SFU] Cleaned up all routes for client ${clientId} in room ${roomId}`
    );
  }

  _removePublisherRoutes(clientId, roomId) {
    const roomRoutes = this.rooms.get(roomId);
    if (!roomRoutes) return;

    const subscribers = roomRoutes.get(clientId);
    if (subscribers && subscribers.size > 0) {
      for (const subId of subscribers) {
        const sub = this.subscribers.get(subId);
        if (sub && sub.subscribingTo === clientId) {
          sub.subscribingTo = null;
        }
      }
      console.log(
        `[SFU] Removed ${subscribers.size} subscriber routes for publisher ${clientId}`
      );
    }
    roomRoutes.delete(clientId);
  }

  _removeSubscriberRoutes(clientId, roomId) {
    const roomRoutes = this.rooms.get(roomId);
    if (!roomRoutes) return;

    for (const [publisherId, subscribers] of roomRoutes) {
      if (subscribers.has(clientId)) {
        subscribers.delete(clientId);
        console.log(
          `[SFU] Removed subscriber ${clientId} from publisher ${publisherId}`
        );
      }
    }
  }

  _generateSfuAnswer(clientId, direction, offerSdp) {
    const answerSdp = {
      type: "answer",
      sdp: `v=0\r\no=sfu ${Date.now()} 1 IN IP4 0.0.0.0\r\ns=-\r\nt=0 0\r\na=group:BUNDLE 0\r\na=msid-semantic:WMS sfu-${direction}-${clientId}\r\nm=audio 9 UDP/TLS/RTP/SAVPF 111\r\nc=IN IP4 0.0.0.0\r\na=rtpmap:111 opus/48000/2\r\na=send${direction === "publish" ? "only" : "recv"}only\r\nm=video 9 UDP/TLS/RTP/SAVPF 96\r\nc=IN IP4 0.0.0.0\r\na=rtpmap:96 VP8/90000\r\na=send${direction === "publish" ? "only" : "recv"}only\r\n`,
    };

    return answerSdp;
  }

  getRoutingTable(roomId) {
    const roomRoutes = this.rooms.get(roomId);
    if (!roomRoutes) return {};

    const table = {};
    for (const [publisherId, subscribers] of roomRoutes) {
      table[publisherId] = Array.from(subscribers);
    }
    return table;
  }

  getStats() {
    return {
      ...this.stats,
      activePublishers: this.publishers.size,
      activeSubscribers: this.subscribers.size,
      activeRooms: this.rooms.size,
      routingTable: this._getAllRoutingTables(),
    };
  }

  _getAllRoutingTables() {
    const tables = {};
    for (const [roomId] of this.rooms) {
      tables[roomId] = this.getRoutingTable(roomId);
    }
    return tables;
  }
}

module.exports = { SfuRouter };
