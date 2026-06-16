const http = require("http");
const { WebSocketServer } = require("ws");
const { RoomManager } = require("./room-manager");
const { SignalingServer } = require("./signaling");
const { SfuRouter } = require("./sfu");

const SIGNALING_PORT = parseInt(process.env.SIGNALING_PORT || "8080", 10);
const SFU_MEDIA_PORT = parseInt(process.env.SFU_MEDIA_PORT || "10000", 10);

async function main() {
  console.log("=".repeat(60));
  console.log("  WebRTC SFU Signaling Server");
  console.log("=".repeat(60));

  const roomManager = new RoomManager();
  const sfu = new SfuRouter(SFU_MEDIA_PORT);
  const signaling = new SignalingServer(roomManager, sfu);

  await sfu.start();

  const httpServer = http.createServer((req, res) => {
    res.setHeader("Content-Type", "application/json");
    res.setHeader("Access-Control-Allow-Origin", "*");

    if (req.url === "/stats") {
      res.writeHead(200);
      res.end(JSON.stringify(sfu.getStats(), null, 2));
    } else if (req.url === "/rooms") {
      res.writeHead(200);
      res.end(JSON.stringify(roomManager.listRooms(), null, 2));
    } else if (req.url.startsWith("/routing/")) {
      const roomId = req.url.replace("/routing/", "");
      const table = sfu.getRoutingTable(roomId);
      res.writeHead(200);
      res.end(JSON.stringify(table, null, 2));
    } else {
      res.writeHead(404);
      res.end(JSON.stringify({ error: "Not found" }));
    }
  });

  const wss = new WebSocketServer({ server: httpServer });

  wss.on("connection", (ws, req) => {
    const clientIp = req.headers["x-forwarded-for"] || req.socket.remoteAddress;
    console.log(`[Server] New WebSocket connection from ${clientIp}`);
    signaling.handleConnection(ws);
  });

  httpServer.listen(SIGNALING_PORT, () => {
    console.log(`[Server] Signaling WebSocket server on ws://localhost:${SIGNALING_PORT}`);
    console.log(`[Server] SFU media relay on udp://localhost:${SFU_MEDIA_PORT}`);
    console.log(`[Server] HTTP API on http://localhost:${SIGNALING_PORT}`);
    console.log(`[Server]   GET /stats    - SFU statistics`);
    console.log(`[Server]   GET /rooms    - Room list`);
    console.log(`[Server]   GET /routing/:roomId - Routing table`);
    console.log("=".repeat(60));
  });

  const shutdown = () => {
    console.log("\n[Server] Shutting down...");
    sfu.stop();
    wss.close();
    httpServer.close();
    process.exit(0);
  };

  process.on("SIGINT", shutdown);
  process.on("SIGTERM", shutdown);
}

main().catch((err) => {
  console.error("[Server] Fatal error:", err);
  process.exit(1);
});
