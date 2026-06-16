const { v4: uuidv4 } = require("uuid");

class Room {
  constructor(roomId) {
    this.roomId = roomId;
    this.members = new Map();
    this.createdAt = Date.now();
  }

  addMember(clientId, ws) {
    this.members.set(clientId, {
      clientId,
      ws,
      joinedAt: Date.now(),
      publishing: false,
      subscribingTo: new Set(),
    });
  }

  removeMember(clientId) {
    const member = this.members.get(clientId);
    if (member) {
      member.subscribingTo.clear();
      this.members.delete(clientId);
    }
    return member;
  }

  getMember(clientId) {
    return this.members.get(clientId);
  }

  getMemberList() {
    return Array.from(this.members.values()).map((m) => ({
      clientId: m.clientId,
      publishing: m.publishing,
      joinedAt: m.joinedAt,
    }));
  }

  getOtherMembers(excludeClientId) {
    const result = [];
    for (const [id, member] of this.members) {
      if (id !== excludeClientId) {
        result.push(member);
      }
    }
    return result;
  }

  isEmpty() {
    return this.members.size === 0;
  }
}

class RoomManager {
  constructor() {
    this.rooms = new Map();
    this.clientRoomMap = new Map();
  }

  createRoom(roomId) {
    if (!roomId) {
      roomId = uuidv4();
    }
    if (this.rooms.has(roomId)) {
      return { success: false, error: "Room already exists", roomId };
    }
    const room = new Room(roomId);
    this.rooms.set(roomId, room);
    return { success: true, roomId, room };
  }

  joinRoom(roomId, clientId, ws) {
    if (!this.rooms.has(roomId)) {
      this.createRoom(roomId);
    }
    const room = this.rooms.get(roomId);

    if (room.members.has(clientId)) {
      return { success: false, error: "Client already in room" };
    }

    if (this.clientRoomMap.has(clientId)) {
      return { success: false, error: "Client already in another room" };
    }

    room.addMember(clientId, ws);
    this.clientRoomMap.set(clientId, roomId);

    return {
      success: true,
      roomId,
      members: room.getMemberList(),
    };
  }

  leaveRoom(clientId) {
    const roomId = this.clientRoomMap.get(clientId);
    if (!roomId) {
      return { success: false, error: "Client not in any room" };
    }

    const room = this.rooms.get(roomId);
    if (!room) {
      this.clientRoomMap.delete(clientId);
      return { success: false, error: "Room not found" };
    }

    const removedMember = room.removeMember(clientId);
    this.clientRoomMap.delete(clientId);

    if (room.isEmpty()) {
      this.rooms.delete(roomId);
    }

    return {
      success: true,
      roomId,
      removedMember,
      remainingMembers: room.isEmpty()
        ? []
        : room.getMemberList(),
      roomDeleted: room.isEmpty(),
    };
  }

  getRoom(roomId) {
    return this.rooms.get(roomId);
  }

  getClientRoom(clientId) {
    const roomId = this.clientRoomMap.get(clientId);
    if (!roomId) return null;
    return this.rooms.get(roomId) || null;
  }

  listRooms() {
    return Array.from(this.rooms.values()).map((room) => ({
      roomId: room.roomId,
      memberCount: room.members.size,
      members: room.getMemberList(),
      createdAt: room.createdAt,
    }));
  }
}

module.exports = { RoomManager, Room };
