const { v4: uuidv4 } = require("uuid");

class SignalingServer {
  constructor(roomManager, sfu) {
    this.roomManager = roomManager;
    this.sfu = sfu;
    this.clients = new Map();
  }

  handleConnection(ws) {
    const clientId = uuidv4();

    this.clients.set(clientId, {
      id: clientId,
      ws,
      roomId: null,
    });

    this.send(ws, {
      type: "welcome",
      clientId,
    });

    ws.on("message", (raw) => {
      try {
        const msg = JSON.parse(raw.toString());
        this.handleMessage(clientId, ws, msg);
      } catch (err) {
        this.send(ws, {
          type: "error",
          message: "Invalid JSON message",
        });
      }
    });

    ws.on("close", () => {
      this.handleDisconnect(clientId);
    });

    ws.on("error", (err) => {
      console.error(`[Signaling] WebSocket error for client ${clientId}:`, err.message);
      this.handleDisconnect(clientId);
    });
  }

  handleMessage(clientId, ws, msg) {
    const clientInfo = this.clients.get(clientId);
    if (!clientInfo) return;

    switch (msg.type) {
      case "join":
        this.handleJoin(clientId, ws, msg);
        break;
      case "leave":
        this.handleLeave(clientId);
        break;
      case "publish-offer":
        this.handlePublishOffer(clientId, msg);
        break;
      case "publish-answer":
        this.handlePublishAnswer(clientId, msg);
        break;
      case "subscribe-offer":
        this.handleSubscribeOffer(clientId, msg);
        break;
      case "subscribe-answer":
        this.handleSubscribeAnswer(clientId, msg);
        break;
      case "ice-candidate":
        this.handleIceCandidate(clientId, msg);
        break;
      case "list-rooms":
        this.handleListRooms(ws);
        break;
      default:
        this.send(ws, {
          type: "error",
          message: `Unknown message type: ${msg.type}`,
        });
    }
  }

  handleJoin(clientId, ws, msg) {
    const { roomId } = msg;
    if (!roomId) {
      this.send(ws, { type: "error", message: "roomId is required" });
      return;
    }

    const result = this.roomManager.joinRoom(roomId, clientId, ws);
    if (!result.success) {
      this.send(ws, { type: "error", message: result.error });
      return;
    }

    const clientInfo = this.clients.get(clientId);
    clientInfo.roomId = roomId;

    this.send(ws, {
      type: "joined",
      roomId,
      clientId,
      members: result.members.filter((m) => m.clientId !== clientId),
      sfuPort: this.sfu.mediaPort,
    });

    const room = this.roomManager.getRoom(roomId);
    const others = room.getOtherMembers(clientId);
    for (const member of others) {
      this.send(member.ws, {
        type: "member-joined",
        roomId,
        clientId,
      });
    }

    this.sfu.onClientJoined(clientId, roomId);

    console.log(
      `[Signaling] Client ${clientId} joined room ${roomId} (${room.members.size} members)`
    );
  }

  handleLeave(clientId) {
    this._removeClientFromRoom(clientId);
  }

  handlePublishOffer(clientId, msg) {
    const { sdp } = msg;
    const clientInfo = this.clients.get(clientId);
    if (!clientInfo || !clientInfo.roomId) {
      this.send(clientInfo?.ws, {
        type: "error",
        message: "Must join a room before publishing",
      });
      return;
    }

    const sfuAnswer = this.sfu.handlePublishOffer(clientId, clientInfo.roomId, sdp);

    this.send(clientInfo.ws, {
      type: "publish-answer",
      clientId: "sfu",
      sdp: sfuAnswer.sdp,
    });

    const room = this.roomManager.getRoom(clientInfo.roomId);
    if (room) {
      const member = room.getMember(clientId);
      if (member) {
        member.publishing = true;
      }

      const others = room.getOtherMembers(clientId);
      for (const other of others) {
        const subOffer = this.sfu.createSubscribeOffer(
          clientId,
          other.clientId,
          clientInfo.roomId
        );

        this.send(other.ws, {
          type: "subscribe-offer",
          publisherId: clientId,
          sdp: subOffer.sdp,
        });
      }
    }

    console.log(`[Signaling] Client ${clientId} published stream to SFU`);
  }

  handlePublishAnswer(clientId, msg) {
    const { sdp } = msg;
    const clientInfo = this.clients.get(clientId);
    if (!clientInfo) return;

    this.sfu.handlePublishAnswer(clientId, clientInfo.roomId, sdp);
  }

  handleSubscribeOffer(clientId, msg) {
    const clientInfo = this.clients.get(clientId);
    if (!clientInfo || !clientInfo.roomId) return;

    this.sfu.handleSubscribeOffer(clientId, clientInfo.roomId, msg);
  }

  handleSubscribeAnswer(clientId, msg) {
    const { publisherId, sdp } = msg;
    const clientInfo = this.clients.get(clientId);
    if (!clientInfo || !clientInfo.roomId) return;

    this.sfu.handleSubscribeAnswer(clientId, publisherId, clientInfo.roomId, sdp);

    const room = this.roomManager.getRoom(clientInfo.roomId);
    if (room) {
      const member = room.getMember(clientId);
      if (member) {
        member.subscribingTo.add(publisherId);
      }
    }

    console.log(
      `[Signaling] Client ${clientId} subscribed to ${publisherId}`
    );
  }

  handleIceCandidate(clientId, msg) {
    const { targetId, candidate } = msg;
    const clientInfo = this.clients.get(clientId);
    if (!clientInfo || !clientInfo.roomId) return;

    if (targetId === "sfu") {
      this.sfu.handleIceCandidate(clientId, clientInfo.roomId, candidate, "publish");
    } else {
      const room = this.roomManager.getRoom(clientInfo.roomId);
      if (!room) return;
      const target = room.getMember(targetId);
      if (target) {
        this.send(target.ws, {
          type: "ice-candidate",
          fromId: clientId,
          candidate,
        });
      }
    }
  }

  handleListRooms(ws) {
    this.send(ws, {
      type: "room-list",
      rooms: this.roomManager.listRooms(),
    });
  }

  handleDisconnect(clientId) {
    const clientInfo = this.clients.get(clientId);
    if (!clientInfo) return;

    if (clientInfo.roomId) {
      this._removeClientFromRoom(clientId);
    }

    this.clients.delete(clientId);
    console.log(`[Signaling] Client ${clientId} disconnected`);
  }

  _removeClientFromRoom(clientId) {
    const clientInfo = this.clients.get(clientId);
    if (!clientInfo || !clientInfo.roomId) return;

    const roomId = clientInfo.roomId;

    this.sfu.onClientLeaving(clientId, roomId);

    const result = this.roomManager.leaveRoom(clientId);
    if (!result.success) return;

    clientInfo.roomId = null;

    for (const member of result.remainingMembers) {
      const memberWs = this._getMemberWs(result.roomId, member.clientId);
      if (memberWs) {
        this.send(memberWs, {
          type: "member-left",
          roomId: result.roomId,
          clientId,
        });
      }
    }

    console.log(
      `[Signaling] Client ${clientId} left room ${roomId}`
    );
  }

  _getMemberWs(roomId, memberId) {
    const room = this.roomManager.getRoom(roomId);
    if (!room) return null;
    const member = room.getMember(memberId);
    return member ? member.ws : null;
  }

  send(ws, data) {
    if (ws.readyState === 1) {
      ws.send(JSON.stringify(data));
    }
  }
}

module.exports = { SignalingServer };
